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
        .property_nullable("age", DataType.INT64()) \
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

**`.property()` and `.vector()` declare a required (`NOT NULL`) value**: every node
of the label must have it, or the write fails with `UniConstraintError`. Declare
an optional one with `.property_nullable()`; for a vector that is
`.property_nullable("embedding", DataType.vector(384))`.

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
    def load_python_plugin(self, module_src: str, module_name: str, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]: ...
    def load_rhai_plugin(self, script: str, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]: ...
    def plugins(self) -> list[tuple[str, int, str]]: ...   # (plugin_id, generation, state), state lowercase e.g. "active"
    def remove_plugin(self, plugin_id: str) -> None: ...    # unloads a loaded plugin; AsyncUni: awaitable
    # Loading an id already installed raises UniPluginError (reason "already_installed").
    # Only in a build with the `wasm-plugins` / `extism-plugins` features (not the default wheel):
    def load_wasm_component(self, wasm_bytes: bytes, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]: ...
    def load_wasm_extism(self, wasm_bytes: bytes, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]: ...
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
    def delete_snapshot(self, snapshot_id: str) -> None: ...
    def bulk_load_applied(self, load_id: str) -> bool: ...   # did the bulk load reach its commit point?
    def recovery_trigger_skips(self) -> list[dict[str, Any]]: ...  # triggers that did not fire for commits recovered at this open

    # Forks (created with session.fork(name)); see references/forks.md
    def list_forks(self) -> list[ForkInfo]: ...
    def fork_info(self, name: str) -> ForkInfo | None: ...
    def check_forks(self, name: str | None = None) -> list[ForkCheck]: ...
    def drop_fork(self, name: str) -> None: ...
    def drop_fork_cascade(self, name: str) -> None: ...
    def tag_fork(self, fork_name: str, tag: str) -> None: ...
    def untag_fork(self, fork_name: str, tag: str) -> None: ...
    def list_fork_tags(self, fork_name: str) -> list[str]: ...
    def diff_fork_primary(self, fork_name: str) -> ForkDiff: ...
    def diff_forks(self, a: str, b: str) -> ForkDiff: ...
    def promote_from_fork(self, fork_name: str, patterns: list[PromotePattern]) -> PromoteReport: ...
    def promote_from_fork_with_options(self, fork_name: str, patterns: list[PromotePattern], options: PromoteOptions) -> PromoteReport: ...

    @property
    def uri(self) -> str: ...
    def metrics(self) -> DatabaseMetrics: ...
    def config(self) -> dict[str, Any]: ...
    def write_lease(self) -> WriteLease | None: ...
    def shutdown(self) -> None: ...
    # Context manager: __enter__ / __exit__
```

> **AsyncUni:** the same methods, all `async` except `builder/session/session_template/schema/rules/xervo/compaction/indexes/metrics/config/write_lease/recovery_trigger_skips/background_task_count` and the property `uri`.

**Module functions.** `transact_with_retry(session, fn, *, max_attempts=5, base_backoff=0.0002, max_backoff=0.05, jitter=0.5)` runs `fn(tx)` in a new transaction, commits it, and runs it again on a retriable conflict; `fn` must not commit itself. `execute_with_retry(session, cypher, params=None, *, ...)` does so for one statement. `async_transact_with_retry` and `async_execute_with_retry` are the async forms. `probe()` reports the installed wheel and its checks, `recommend()` names the wheel that fits this host.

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
    # One statement of any kind: a read as query() runs it, a write in a transaction of its
    # own that is committed at once, `uni.admin.*` outside any transaction. No parameters.
    def run(self, cypher: str) -> QueryResult: ...

    def locy(self, program: str, params: dict[str, Any] | None = None) -> LocyResult: ...
    def locy_with(self, program: str) -> SessionLocyBuilder: ...
    def rules(self) -> RuleRegistry: ...
    def compile_locy(self, program: str) -> CompiledProgram: ...

    def prepare(self, cypher: str) -> PreparedQuery: ...
    def prepare_locy(self, program: str) -> PreparedLocy: ...

    def tx(self) -> Transaction: ...
    def tx_with(self) -> TransactionBuilder: ...
    def scratch(self) -> Transaction: ...   # like tx(), but commit() is refused: its writes are always discarded

    def fork(self, name: str) -> ForkBuilder: ...   # .new_() / .ttl(timedelta), then .build() -> Session
    def fork_schema(self) -> ForkSchemaBuilder: ...   # .label(name) / .edge_type(name, from_labels, to_labels), then .apply()
    def is_forked(self) -> bool: ...
    def flush(self) -> None: ...
    def bulk_load_applied(self, load_id: str) -> bool: ...   # for a load run through this session, on a fork too

    def pin_to_version(self, snapshot_id: str) -> None: ...
    def pin_to_timestamp(self, epoch_secs: float) -> None: ...
    def refresh(self) -> None: ...
    def is_pinned(self) -> bool: ...

    def add_hook(self, name: str, hook: Any) -> None: ...
    def remove_hook(self, name: str) -> bool: ...
    def list_hooks(self) -> list[str]: ...
    def clear_hooks(self) -> None: ...
    def watch(self) -> CommitStream: ...
    def watch_with(self) -> WatchBuilder: ...
    def cancel(self) -> None: ...
    def cancellation_token(self) -> CancellationToken: ...
    def id(self) -> str: ...
    def capabilities(self) -> SessionCapabilities: ...
    def metrics(self) -> SessionMetrics: ...

    # Plugins of this session only (Uni.load_python_plugin installs for the whole database)
    def load_python_plugin(self, module_src: str, module_name: str, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]: ...
    # Decorators that declare functions of the plugin under construction, installed by finalize_plugin():
    def scalar_fn(self, name: str, args: Any, returns: str, vectorized: bool=False, determinism: str='pure', null_handling: str='propagate') -> Callable[..., Any]: ...
    def aggregate_fn(self, name: str, args: Any, returns: str, determinism: str='pure', null_handling: str='propagate') -> Callable[..., Any]: ...
    def procedure(self, name: str, args: Any, yields: Any, mode: str='read', null_handling: str='user_handled') -> Callable[..., Any]: ...
    def set_plugin_id(self, plugin_id: str) -> None: ...
    def set_plugin_version(self, version: str) -> None: ...
    def finalize_plugin(self, plugin_id: str, version: str | None=None, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]: ...
    # Context manager: __enter__ / __exit__
```

> **AsyncSession:** the same methods, all `async` except the builder factories (`query_with/locy_with/tx_with/fork/fork_schema`), `params`, `rules`, `set_plugin_id/set_plugin_version` and the decorators `scalar_fn/aggregate_fn/procedure`.

**A plugin in Python** (called as `<plugin id>.<name>`):

```python
@session.scalar_fn("twice", args=["int"], returns="int")
def twice(x):
    return x * 2

session.finalize_plugin("my.plugin")
session.query("RETURN my.plugin.twice(21) AS v")[0]["v"]   # 42
```

A null argument makes the result null without a call; `null_handling="user_handled"` calls the function with `None`. An aggregate skips such rows likewise. A procedure's `yields` are types, or `"name:type"` with the name as the key of the dicts it returns.

**Hooks.** An object with any of `before_query(ctx)`, `after_query(ctx, metrics)`, `before_commit(ctx)`, `after_commit(ctx, result)`; `ctx` is a dict. A `before_*` that raises rejects the statement or the commit (`UniHookRejectedError`). `ctx` of the query hooks has `session_id`, `query_text`, `query_type` and, before, `params`, after, `outcome` (`"completed"`, `"failed"`, `"cancelled"`); that of the commit hooks `session_id`, `tx_id`, `mutation_count`.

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
| `.explain()` | `ExplainOutput` | yes |
| `.profile()` | `tuple[QueryResult, ProfileOutput]` | yes |

`ExplainOutput` has `plan_text: str`, `warnings: list[str]`, `cost_estimates`, `index_usage` and `suggestions`.

### TxQueryBuilder (`tx.query_with(cypher)`)

| Method | Returns | Terminal? |
|---|---|---|
| `.param(name, value)` | self | |
| `.timeout(seconds)` | self | |
| `.max_memory(bytes)` | self | |
| `.cancellation_token(token)` | self | |
| `.fetch_all()` | `QueryResult` | yes |
| `.fetch_one()` | `Row \| None` | yes |
| `.execute()` | `ExecuteResult` | yes |
| `.cursor()` | `QueryCursor` | yes |
| `.profile()` | `tuple[QueryResult, ProfileOutput]` | yes |

It has no `.params(dict)`: call `.param(name, value)` once per parameter.

### TxExecuteBuilder (`tx.execute_with(cypher)`)

`.param(name, value)`, `.params(dict)`, `.timeout(seconds)`, `.max_memory(bytes)`, `.cancellation_token(token)` -> self. Terminals:
- `.run()` -> `ExecuteResult` (mutation counters from the tx's private L0).
- `.profile()` -> `tuple[ExecuteResult, ProfileOutput]` (counters + per-operator timings/memory). The async variant on `AsyncTxExecuteBuilder.profile()` is awaitable.

`ProfileOutput` has `total_time_ms`, `peak_memory_bytes`, `plan_text`, `logical_planning_ms`, `physical_planning_ms`, `physical_plans` and `operators`: one dict per physical operator (children first) with `operator`, `actual_rows: int | None`, `time_ms: float | None`, `memory_bytes` and, when reported, `index_hits`. `None` means unmeasured, never zero (an operator that ran and produced nothing reports `0`). `time_ms` is the operator's own compute time, excluding children; it is `None` for a full sort and for hash, cross and nested-loop joins, whose engine metric is known to be wrong.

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
| `.max_memory(bytes)` | self | |
| `.with_config(dict \| LocyConfig)` | self (the setters above win over it, in either order) | |
| `.cancellation_token(token)` | self | |
| `.run()` | `LocyResult` | yes |
| `.explain()` | `LocyExplainOutput`: `plan_text`, `strata_count`, `rule_names`, `has_recursive_strata`, `warnings`, `command_count` | yes |
| `.profile()` | `tuple[LocyResult, LocyProfileOutput]`: `total_time_ms`, `peak_memory_bytes`, `plan_text`, `strata`, `phases`, `commands` | yes |

### TxLocyBuilder (`tx.locy_with(program)`)

Same methods as SessionLocyBuilder, including `.params(dict)`, without `.explain()`.

`.cancellation_token(token)` races the token against the whole evaluation, so a long-running fixpoint is cancellable, not merely at statement boundaries; it raises `UniCancelledError`. `Transaction.cancel()` likewise reaches `tx.locy()` / `tx.locy_with()` and `tx.apply()`, not just the transaction's Cypher statements.

### ApplyBuilder (`tx.apply_with(derived)`)

`.require_fresh(bool)` (the default: refused with `UniStaleDerivedFactsError` if anything was committed since the evaluation), `.allow_stale()`, `.max_version_gap(int)` -> self. A `DerivedFactSet` can be applied once, and a refused `apply` uses it up: evaluate again. Terminal: `.run()` -> `ApplyResult`.

---

## 9. Schema Builders

```python
class SchemaBuilder:
    def current(self) -> dict[str, Any]: ...
    def current_typed(self) -> Schema: ...
    def label(self, name: str, description: str | None = None) -> LabelBuilder: ...
    def edge_type(self, name: str, from_labels: list[str], to_labels: list[str], description: str | None = None) -> EdgeTypeBuilder: ...
    def apply(self) -> None: ...

class LabelBuilder:
    def property(self, name: str, data_type: str | DataType, description: str | None = None) -> LabelBuilder: ...   # required (NOT NULL)
    def property_nullable(self, name: str, data_type: str | DataType, description: str | None = None) -> LabelBuilder: ...   # optional
    def vector(self, name: str, dimensions: int) -> LabelBuilder: ...   # required (NOT NULL)
    def index(self, property: str, index_type: str | dict[str, Any]) -> LabelBuilder: ...
    def unique(self, properties: str | list[str]) -> LabelBuilder: ...  # UNIQUE constraint; apply() raises UniConstraintError over existing duplicates
    def done(self) -> SchemaBuilder: ...
    def apply(self) -> None: ...

class EdgeTypeBuilder:
    def property(self, name: str, data_type: str | DataType, description: str | None = None) -> EdgeTypeBuilder: ...   # required (NOT NULL)
    def property_nullable(self, name: str, data_type: str | DataType, description: str | None = None) -> EdgeTypeBuilder: ...   # optional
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
| `.on_progress(Callable[[BulkProgress], None])` | self (`BulkProgress`: `phase`, `rows_processed`, `total_rows`, `current_label`, `elapsed_secs`; do not call the writer from it) |
| `.skip_before_triggers(bool)` | self (default: a synchronous before-trigger on a loaded label refuses the load) |
| `.build()` | `BulkWriter` |

### BulkWriter

```python
class BulkWriter:
    @property
    def load_id(self) -> str: ...   # pass to db.bulk_load_applied(); readable after commit() or abort() too
    def insert_vertices(self, label: str, vertices: list[dict[str, Any]]) -> list[int]: ...
    def insert_edges(self, edge_type: str, edges: list[tuple[int, int, dict[str, Any]]]) -> None: ...
    def stats(self) -> BulkStats: ...
    def touched_labels(self) -> list[str]: ...
    def touched_edge_types(self) -> list[str]: ...
    def commit(self) -> BulkStats: ...
    def abort(self) -> None: ...
    # Context manager: __enter__ / __exit__
```

**A load does not belong to its transaction.** `writer.commit()` (or `appender.finish()`) alone makes it durable and visible to every session. Committing the transaction afterwards adds nothing, and rolling it back does not undo the load.

`insert_vertices` applies defaults, the declared form and **auto-embedding** like a Cypher `CREATE`: with an `embedding` index config and no Xervo runtime it raises (supply the vector or configure a runtime). Vector dimensions are checked even with `validate_constraints(False)`. A call refused before it takes its rows has no effect; one that fails while storing them ends the load (`UniBulkLoadFailedError` from every later call, `commit()` included), as any failed `append` does.

### StreamingAppender (`tx.appender(label)` or `tx.appender_builder(label).build()`)

`TxAppenderBuilder`: `.batch_size(int)`, `.defer_vector_indexes(bool)`, `.defer_scalar_indexes(bool)`, `.max_buffer_size_bytes(int)`, `.skip_before_triggers(bool)`, as above; terminal `.build()`.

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

`RuleInfo`: `name`, `clause_count`, `is_recursive`. A session takes the database's rules when it is opened: register with `db.rules()` before `db.session()`, or register on the session. `CompiledProgram` (`session.compile_locy()`): `num_strata`, `num_rules`, `rule_names`.

### Compaction (`db.compaction()`)

`compact(name: str) -> CompactionStats`, `wait() -> None`. `CompactionStats`: `tables_optimized`, `fragments_removed`, `fragments_added`, `files_removed`, `files_added`, `bytes_reclaimed`, `duration_secs`, `semantic_passes`, `crdt_merges`.

### Indexes (`db.indexes()`)

`list(label=None) -> list[IndexDefinitionInfo]`, `rebuild(label, background=False) -> str|None`, `rebuild_status() -> list[IndexRebuildTaskInfo]`, `retry_failed() -> list[str]`. `IndexDefinitionInfo`: `name`, `index_type`, `label`, `properties`, `state`. `IndexRebuildTaskInfo`: `id`, `label`, `status`, `created_at`, `started_at`, `completed_at`, `error`, `retry_count`.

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

`mutations_committed: int`, `version: int`, `started_at_version: int`, `wal_lsn: int`, `duration_secs: float`, `rules_promoted: int`, `rule_promotion_errors: list[RulePromotionError]` (`rule_text`, `error`), `.version_gap() -> int`.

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
    notices: list[str]                      # answers a bound cut short, each naming the option to raise
    compile_warnings: list[dict[str, str]]
    metrics: QueryMetrics

    def has_warning(self, code: str) -> bool: ...
    def derived_facts(self, rule: str) -> list[dict[str, Any]] | None: ...
    def rows(self) -> list[dict[str, Any]] | None: ...
    def columns(self) -> list[str] | None: ...
    def warnings_list(self) -> Any: ...
    @property
    def iterations(self) -> int: ...
    @property
    def timed_out(self) -> bool: ...
    @property
    def incomplete(self) -> dict[str, Any] | None: ...   # set only with allow_partial; None = complete
```

**Command results.** `command_results` has one entry per command, in order. `CALIBRATE` and `VALIDATE` give a `dict` (`references/neural-predicates.md`), every other command an object with `command_type: str` and:

| Class | `command_type` | Fields |
|---|---|---|
| `QueryCommandResult` | `"query"` | `rows: list[dict[str, Any]]` |
| `CypherCommandResult` | `"cypher"` | `rows: list[dict[str, Any]]` |
| `DeriveCommandResult` | `"derive"` | `affected: int` |
| `ExplainCommandResult` | `"explain"` | `tree`: nested dicts with `rule`, `bindings`, `children`, `graph_fact`, `proof_probability`, ... |
| `AbduceCommandResult` | `"abduce"` | `modifications: list[dict[str, Any]]` |
| `AssumeCommandResult` | `"assume"` | `results` (one per command of the body), `derived` (rule -> facts in the hypothetical state), `rows` (of the first body result that has some) |

`.derived` materializes full rule relations synchronously and can raise an
execution error; async callers can use `await result.derived_async()`.
`rows()` and `columns()` are methods. Do not confuse these with the
`QueryResult.rows` property or with `derived_fact_set`, the mutations for apply.

### LocyStats

`strata_evaluated`, `total_iterations`, `derived_nodes`, `derived_edges`, `queries_executed`, `mutations_executed`: `int`. `evaluation_time_secs: float`, `peak_memory_bytes: int`. For `ASSUME` and other hypothetical runs: `hypothetical_strata_evaluated`, `hypothetical_strata_reused`, `hypothetical_facts_derived`, `sequenced_strata_evaluated`, `sequenced_strata_reused`: `int`.

### DerivedFactSet

Opaque wrapper from `LocyResult.derived_fact_set`, passed to `tx.apply()`. Properties: `evaluated_at_version`, `vertex_count`, `edge_count`, `fact_count`: `int`. `vertices: dict[str, list[dict]]`, `edges: list[dict]`, `is_empty() -> bool`.

### Node

`.id`/`.element_id: Vid`, `.labels: list[str]`, `.properties: dict[str, Any]`. Dict-like access, hashable.

### Edge

`.id`/`.element_id: Eid`, `.type: str`, `.start_id: Vid`, `.end_id: Vid`, `.properties: dict[str, Any]`. Dict-like access.

### Path

`.nodes: list[Node]`, `.edges: list[Edge]`, `.start`/`.end: Node|None`, `.is_empty() -> bool`, `len(path)` = hops.

### QueryMetrics

`parse_time_ms`, `plan_time_ms`, `exec_time_ms`, `total_time_ms`: `float`. `rows_returned`, `rows_scanned`, `bytes_read`, `l0_reads`, `storage_reads`, `cache_hits`: `int`. `plan_cache_hit: bool`. Work counters, all `int`: `index_scans`, `index_comparisons`, `scans_reported`, `vector_index_scans`, `fts_index_scans`, `searches_reported`, `branch_scans`, `snapshot_reads`, `lance_iops`, `subquery_executions`, `physical_plans`, `shortest_path_searches`, `shortest_path_adjacency_reads`, `rewrites_declined`; also `physical_plan_time_ms: float` and `rewrites_declined_by_reason: dict[str, int]`.

### QueryWarning

`code: str`, `message: str`.

### DatabaseMetrics (`db.metrics()`)

`uptime_secs`, `active_sessions`, `total_queries`, `total_commits`, `schema_version`, `wal_size_bytes`, `wal_lsn`; buffer and storage: `l0_mutation_count`, `l0_estimated_size_bytes`, `l1_run_count`, `compaction_in_progress`; write throttle: `write_throttle_pressure`, `write_throttle_waits`, `write_throttle_wait_time_secs`, `writes_stalled`; caches: `storage_metadata_cache_bytes`, `storage_index_cache_bytes`, `property_cache_bytes`, `adjacency_cache_bytes`, `adjacency_cache_max_bytes`, `adjacency_cache_evictions`, `adjacency_cache_warms`, `adjacency_cache_oversize_admissions`, `adjacency_overlay_bytes`, `adjacency_shadow_bytes`.

### SessionMetrics (`session.metrics()`) and SessionCapabilities (`session.capabilities()`)

Metrics: `session_id`, `active_since_secs`, `queries_executed`, `locy_evaluations`, `total_query_time_secs`, `transactions_committed`, `transactions_rolled_back`, `total_rows_returned`, `total_rows_scanned`, `plan_cache_hits`, `plan_cache_misses`, `plan_cache_size`. Capabilities: `can_write`, `can_pin`, `isolation`, `has_notifications`, `write_lease`.

### Dates, times and durations

A value comes back as Python's own type if that holds it exactly, otherwise as a finer type. Nothing is rounded.

| Value | Python type | Is a |
|---|---|---|
| Date, time or datetime of whole microseconds | `date`, `time`, `datetime` | |
| Time or datetime with nanoseconds | `uni_db.Time`, `uni_db.DateTime` (`.nanosecond`: 0 to 999, past `.microsecond`) | `time`, `datetime` |
| Duration of days and less than a day of whole microseconds, of one sign | `timedelta` | |
| Any other duration without months: `PT24H`, `P1DT-1H`, nanoseconds | `uni_db.Duration` | `timedelta` |
| Duration with months, or longer than a `timedelta` | `uni_db.CalendarDuration` | no `timedelta`: no length, no order |
| Date before year 1 or after 9999 | `uni_db.WideDate` | no `date`, but compares with one |

```python
from datetime import timedelta
from uni_db import CalendarDuration, DateTime, Duration

day = session.query("RETURN duration('PT24H') AS d")[0]["d"]   # a Duration
day == timedelta(days=1)   # True: Python compares the length
day.parts                  # DurationParts(months=0, days=0, seconds=86400, nanoseconds=0)

month = CalendarDuration(months=1)
session.query("RETURN date('2024-01-31') + $m AS d", {"m": month})[0]["d"]   # 2024-02-29
```

To the database 24 hours are not a day: `parts` (a `DurationParts`: `months`, `days`, `seconds`, `nanoseconds`) keeps the counts as written, and those go back to it. `X.of(value)` makes the finer type from Python's own type or ISO 8601 text, for all five types; `fromisoformat` and `isoformat` read and write text. `plain_datetime + duration` is Python's own sum and drops nanoseconds: write `duration + at` or `DateTime.of(at) + duration`. A `datetime` in a named zone has a `zoneinfo.ZoneInfo`, or a `uni_db.ZoneOffset` (`key`, the zone's name) where this Python has no such rules for it.

### Value, UniId, SparseVector, Btic

Results are plain Python values. `Value` states a type explicitly: `Value.null()`, `.bool(v)`, `.int(v)`, `.float(v)`, `.string(v)`, `.bytes(v)`, `.vector(list[float])`, `.binary_vector(bytes)`, `.btic(literal)`; `type_name`, `is_null()`, `is_bool()`, `is_int()`, `is_float()`, `is_string()`, `is_btic()`, `to_python()`. `UniId(multibase)`: `to_multibase()`, `as_bytes()`. `SparseVector(indices, values)` or `SparseVector.from_dict({term: weight})`: `indices`, `values`, `to_dict()`. `Btic(literal)`: see `references/btic.md`.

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
    # Every parameter is a read-only property of the same name; an unset timeout_secs reads None
    def register_classifier(self, alias: str, callable: Callable[..., Any], calibrator: Calibrator | None=None) -> None: ...
    def classifier_aliases(self) -> list[str]: ...
```

`Calibrator` is the fitted calibrator that a `CALIBRATE` command returns: `method`, `apply(raw)`, `apply_batch(raws)`, and callable itself.

### DataType

Simple: `STRING()`, `INT32()`, `INT64()`, `FLOAT32()`, `FLOAT64()`, `BOOL()`, `TIMESTAMP()`, `DATE()`, `TIME()`, `DATETIME()`, `DURATION()`, `JSON()`, `BTIC()`, `BYTES()`. Parameterized: `vector(dimensions)`, `sparse_vector(dimensions)`, `list(element_type)`, `map(key_type, value_type)`, `crdt(crdt_type)`.

### CrdtType

`G_COUNTER`, `G_SET`, `OR_SET`, `LWW_REGISTER`, `LWW_MAP`, `RGA`, `VECTOR_CLOCK`, `VC_REGISTER` -- all static factories.

### WriteLease

`WriteLease.LOCAL()` (default: OS lock for a local store, renewed lease for an object store), `WriteLease.UNENFORCED()` (no lock; one writer by convention), `WriteLease.DYNAMODB(table: str)` (not implemented; the open fails). A second writable open raises `UniStoreLockedError`.

### Schema Info Types

```python
class LabelInfo:
    name: str; description: str | None; count: int; properties: list[PropertyInfo]
    indexes: list[IndexInfo]; constraints: list[ConstraintInfo]
class EdgeTypeInfo:
    name: str; description: str | None; count: int
    source_labels: list[str]; target_labels: list[str]
    properties: list[PropertyInfo]; indexes: list[IndexInfo]; constraints: list[ConstraintInfo]
class PropertyInfo:
    name: str; data_type: str; nullable: bool; is_indexed: bool; description: str | None
class ConstraintInfo:
    name: str; constraint_type: str; properties: list[str]; enabled: bool
class IndexInfo:
    name: str; index_type: str; properties: list[str]; status: str
class SnapshotInfo:
    snapshot_id: str; name: str | None; created_at: str; version_hwm: int
class Schema:   # db.schema().current_typed(); all but label_info() are properties
    version: int; label_names: list[str]; edge_type_names: list[str]
    label_count: int; edge_type_count: int
    def label_info(self, name: str) -> LabelInfo | None: ...
class Params:   # session.params()
    def set(self, key: str, value: Any) -> None: ...
    def get(self, key: str) -> Any | None: ...
    def unset(self, key: str) -> Any | None: ...
    def get_all(self) -> dict[str, Any]: ...
    def set_all(self, params: dict[str, Any]) -> None: ...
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

Both binders: `.param(name, value)` -> self, terminal `.execute()`.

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
    redacted: bool   # a policy keeps some names from this session: they are left out, and mutation_count is 0
class WatchBuilder:
    def labels(self, labels: list[str]) -> WatchBuilder: ...
    def edge_types(self, types: list[str]) -> WatchBuilder: ...
    def debounce(self, seconds: float) -> WatchBuilder: ...
    def exclude_session(self, session_id: str) -> WatchBuilder: ...   # pass session.id() to skip a session's own commits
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
    def raw_runtime(self) -> ModelRuntime | None: ...   # pass to UniBuilder.xervo_runtime()
    def prefetch(self, aliases: list[str]) -> None: ...
    def prefetch_all(self) -> None: ...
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
    # Text analysis with a kniv v7 model; `input` is a str, a list of str (one document
    # each) or a list of {"speaker", "text"} turns. Details: references/xervo.md
    def extract_facts(self, input, *, alias=None, relations=None, entity_types=None,
                      schema=None, top_per_pair=None, rel_offsets=None) -> list[ExtractedFact]: ...
    def extract_entities(self, input, *, alias=None, entity_types=None, schema=None) -> list[ExtractedEntity]: ...
    def analyze_words(self, input, *, alias=None) -> list[AnalyzedWord]: ...
    def analyze_sentences(self, input, *, alias=None) -> list[AnalyzedSentence]: ...

class ModelRuntime:   # one resident copy of the models, shared by several databases
    @staticmethod
    def from_catalog_str(json: str) -> ModelRuntime: ...
    @staticmethod
    def from_catalog_file(path: str) -> ModelRuntime: ...
    @staticmethod
    async def from_catalog_str_async(json: str) -> ModelRuntime: ...
    @staticmethod
    async def from_catalog_file_async(path: str) -> ModelRuntime: ...
    def contains_alias(self, alias: str) -> bool: ...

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
  |     +-- UniEdgeEndpointError          (endpoint lacks the edge type's declared labels; .edge_type, .endpoint, .labels, .allowed)
  |     +-- UniEdgeIdentityError          (SET/REMOVE named other endpoints or type; .eid, .stored, .requested)
  +-- UniConstraintConflictError          (commit-time uniqueness race; retriable)
  +-- UniParseError
  +-- UniQueryError
  |     +-- UniParameterMissingError      (a $param was not supplied)
  |     +-- UniEphemeralWriteError        (write to a return-only vNode/vRelationship; .kind, .id)
  |     +-- UniLocyCompileError           (a Locy program does not compile)
  |     +-- UniLocyRuntimeError           (a Locy program failed while it ran)
  |     +-- UniModelCalibrationNotRegisteredError (model declares a calibration its classifier lacks; .model, .declared, .registered)
  +-- UniTriggerRejectedError             (a before-trigger vetoed the commit; .trigger, .reason)
  +-- UniTypeError
  +-- UniRegexBacktrackLimitError         (.pattern)
  +-- UniTransactionError
  |     +-- UniUncommittedWritesError     (operation cannot run with uncommitted writes)
  |     +-- UniTransactionRollbackOnlyError (a statement failed; only rollback() succeeds)
  +-- UniTransactionConflictError / UniTransactionAlreadyCompletedError / UniTransactionExpiredError
  +-- UniCommitTimeoutError
  +-- UniLockTimeoutError                 (FOR UPDATE row lock wait; retriable)
  +-- UniStoreRestoredError               (a snapshot restored, or a property renamed/dropped, since it began; retriable)
  +-- UniWriteStalledError                (write throttle hard limit with compaction disabled; .l1_runs, .hard_limit)
  +-- UniMemoryLimitExceededError
  +-- UniTimeoutError
  +-- UniGraphComputeIncompleteError      (graph algorithm out of time/iterations/work; .reason, .algorithm, .elapsed_ms, .iterations, .work_charged, .work_budget)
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
  +-- UniLocyIncompleteError              (timeout or iteration/depth limit; .reason, .elapsed_ms, .limit_ms, .max_iterations,
  |                                        .completed_strata, .total_strata, .incomplete_rules, .skipped_rules, .complement_rules_affected)
  +-- UniBulkCommitIncompleteError        (committed, publish finishing in background; do not retry)
  +-- UniBulkCommitOutcomeUnknownError    (reopen, then check bulk_load_applied(load_id))
  +-- UniBulkLoadFailedError              (an insert/append failed after taking rows; nothing stored, start a new load; .load_id, .reason)
  +-- UniBulkLoadBlockedByTriggerError    (a sync before-trigger watches the load; .trigger, .target)
  +-- UniBulkLoadUnsupportedError         (backend cannot stage; .reason)
  +-- UniForkNotFoundError / UniForkAlreadyExistsError / UniForkInUseError (.holder_count)
  +-- UniForkInflightTxError / UniForkHasChildrenError / UniForkSubtreeInUseError
  +-- UniForkTaggedError                  (drop refused while the fork has tags; .name, .tags)
  +-- UniForkDamagedError                 (files of the fork are not there; .name, .state, .tables, .missing)
  +-- UniForkBudgetExceededError (.current, .max) / UniForkLifecycleError (.name, .stage) / UniForkCorruptRegistryError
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

<!-- doc-run: skip reason="needs a model provider" -->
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
db = Uni.temporary()
session = db.session()
with session.tx() as tx:
    tx.execute("CREATE (:Person {name: 'Ann'})-[:KNOWS]->(:Person {name: 'Ben'})-[:KNOWS]->(:Person {name: 'Cy'})")
    tx.commit()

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

session.query("MATCH (a)-[:REACHES]->(b) RETURN count(*) AS n")[0]["n"]   # 3
```
