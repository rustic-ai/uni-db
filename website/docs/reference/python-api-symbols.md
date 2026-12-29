<!-- GENERATED FILE — DO NOT EDIT.
     Regenerate with: python3 scripts/gen_python_api_reference.py
     Source of truth: bindings/uni-db/uni_db/__init__.pyi -->

# Python API — Symbol Reference

Complete symbol surface of the `uni_db` Python bindings, **generated from `bindings/uni-db/uni_db/__init__.pyi`** at version 7.0.2.

This page is exhaustive and always in sync with the type stubs — it is regenerated in CI. For narrative documentation, worked examples and the recommended patterns, start at the [Python API guide](python-api.md).

**234 classes, 6 module functions.**

---

## Module `uni_db`

Functions and constants importable from `uni_db` itself.

| Signature | Description |
|---|---|
| `transact_with_retry(session: Session, fn: Callable[[Transaction], T], *, max_attempts: int=5, base_backoff: float=0.0002, max_backoff: float=0.05, jitter: float=0.5) -> T` | — |
| `execute_with_retry(session: Session, cypher: str, params: dict[str, Any] | None=None, *, max_attempts: int=5, base_backoff: float=0.0002, max_backoff: float=0.05, jitter: float=0.5) -> ExecuteResult` | — |
| `async async_transact_with_retry(session: AsyncSession, fn: Callable[[AsyncTransaction], Awaitable[T]], *, max_attempts: int=5, base_backoff: float=0.0002, max_backoff: float=0.05, jitter: float=0.5) -> T` | — |
| `async async_execute_with_retry(session: AsyncSession, cypher: str, params: dict[str, Any] | None=None, *, max_attempts: int=5, base_backoff: float=0.0002, max_backoff: float=0.05, jitter: float=0.5) -> ExecuteResult` | — |
| `probe() -> dict[str, Any]` | Report the installed wheel variant and its host runtime checks. |
| `recommend() -> str` | Name the published uni-db wheel best suited to this host. |

**Constants**

| Name | Type |
|---|---|
| `RETRIABLE_EXCEPTIONS` | `tuple[type[BaseException], ...]` |
| `VARIANT` | `str` |

---

## `AbduceCommandResult`

Result from a Locy ABDUCE command.

| Signature | Description |
|---|---|
| `command_type: str` *(property)* | — |
| `modifications: list[dict[str, Any]]` *(property)* | — |
| `__getitem__(key: str) -> Any` | — |

---

## `AnalyzedSentence`

One sentence from ``Xervo.analyze_sentences``: the rows of ``uni.nlp.sentences``.

**Attributes**

| Name | Type |
|---|---|
| `doc` | `int` |
| `window` | `int` |
| `sentence` | `int` |
| `text` | `str` |
| `start` | `int | None` |
| `end` | `int | None` |
| `turn` | `int | None` |
| `speaker` | `str | None` |
| `sentiment` | `str | None` |
| `acts` | `list[str]` |
| `act_scores` | `dict[str, float]` |
| `whole` | `bool` |
| `model_alias` | `str` |
| `model_id` | `str` |

---

## `AnalyzedWord`

One word from ``Xervo.analyze_words``: the rows of ``uni.nlp.words``.

**Attributes**

| Name | Type |
|---|---|
| `doc` | `int` |
| `window` | `int` |
| `sentence` | `int | None` |
| `word` | `int` |
| `text` | `str` |
| `start` | `int | None` |
| `end` | `int | None` |
| `turn` | `int | None` |
| `speaker` | `str | None` |
| `pos` | `str | None` |
| `morph` | `str | None` |
| `lemma` | `str | None` |
| `head` | `int | None` |
| `deprel` | `str | None` |
| `model_alias` | `str` |
| `model_id` | `str` |

---

## `ApplyBuilder`

Fluent builder for applying derived facts.

| Signature | Description |
|---|---|
| `require_fresh(require: bool) -> ApplyBuilder` | — |
| `allow_stale() -> ApplyBuilder` | — |
| `max_version_gap(gap: int) -> ApplyBuilder` | — |
| `run() -> ApplyResult` | — |

---

## `ApplyResult`

Result of applying a DerivedFactSet to a transaction.

**Attributes**

| Name | Type |
|---|---|
| `facts_applied` | `int` |
| `facts_unmatched` | `int` |
| `version_gap` | `int` |
| `warnings` | `list[QueryWarning]` |

---

## `AssumeCommandResult`

Result from a Locy ASSUME command.

| Signature | Description |
|---|---|
| `command_type: str` *(property)* | — |
| `results: list[QueryCommandResult | AssumeCommandResult | ExplainCommandResult | AbduceCommandResult | DeriveCommandResult | CypherCommandResult]` *(property)* | — |
| `derived: dict[str, list[dict[str, Any]]]` *(property)* | — |
| `rows: list[dict[str, Any]]` *(property)* | — |
| `__getitem__(key: str) -> Any` | — |

---

## `AsyncApplyBuilder`

Async fluent builder for applying derived facts.

| Signature | Description |
|---|---|
| `require_fresh(require: bool) -> AsyncApplyBuilder` | — |
| `allow_stale() -> AsyncApplyBuilder` | — |
| `max_version_gap(gap: int) -> AsyncApplyBuilder` | — |
| `async run() -> ApplyResult` | — |

---

## `AsyncBulkWriter`

Async bulk writer for high-throughput data ingestion.

| Signature | Description |
|---|---|
| `load_id: str` *(property)* | The load's id; still readable after ``commit`` or ``abort``. |
| `async insert_vertices(label: str, vertices: list[dict[str, Any]]) -> list[int]` | Stage ``vertices`` of ``label``; returns their vertex ids. |
| `async insert_edges(edge_type: str, edges: list[tuple[int, int, dict[str, Any]]]) -> None` | — |
| `stats() -> BulkStats` | — |
| `touched_labels() -> list[str]` | — |
| `touched_edge_types() -> list[str]` | — |
| `async commit() -> BulkStats` | — |
| `async abort() -> None` | — |

---

## `AsyncCommitStream`

Async iterator over commit notifications.

| Signature | Description |
|---|---|
| `async close() -> None` | — |

---

## `AsyncCompaction`

Facade for compaction operations (async).

| Signature | Description |
|---|---|
| `async compact(name: str) -> CompactionStats` | — |
| `async wait() -> None` | — |

---

## `AsyncEdgeTypeBuilder`

Async builder for defining an edge type.

| Signature | Description |
|---|---|
| `property(name: str, data_type: str | DataType, *, description: str | None=None) -> AsyncEdgeTypeBuilder` | Declare a NOT NULL property of the edge type. |
| `property_nullable(name: str, data_type: str | DataType, *, description: str | None=None) -> AsyncEdgeTypeBuilder` | — |
| `unique(properties: str | builtins.list[str]) -> AsyncEdgeTypeBuilder` | Declare a UNIQUE constraint over one property or a list of properties. |
| `done() -> AsyncSchemaBuilder` | — |
| `async apply() -> None` | — |

---

## `AsyncForkBuilder`

Async builder returned by `AsyncSession.fork(name)`.

| Signature | Description |
|---|---|
| `new_() -> AsyncForkBuilder` | — |
| `ttl(ttl: timedelta) -> AsyncForkBuilder` | — |
| `async build() -> AsyncSession` | — |

---

## `AsyncForkSchemaBuilder`

Async builder returned by `AsyncSession.fork_schema()`.

| Signature | Description |
|---|---|
| `label(name: str, description: str | None=None) -> AsyncForkSchemaBuilder` | — |
| `edge_type(name: str, from_labels: list[str], to_labels: list[str], description: str | None=None) -> AsyncForkSchemaBuilder` | — |
| `async apply() -> None` | — |

---

## `AsyncIndexes`

Facade for index management (async).

| Signature | Description |
|---|---|
| `list(label: str | None=None) -> builtins.list[IndexDefinitionInfo]` | — |
| `async rebuild(label: str, background: bool=False) -> str | None` | — |
| `async rebuild_status() -> builtins.list[IndexRebuildTaskInfo]` | — |
| `async retry_failed() -> builtins.list[str]` | — |

---

## `AsyncLabelBuilder`

Async builder for defining a vertex label.

| Signature | Description |
|---|---|
| `property(name: str, data_type: str | DataType, *, description: str | None=None) -> AsyncLabelBuilder` | — |
| `property_nullable(name: str, data_type: str | DataType, *, description: str | None=None) -> AsyncLabelBuilder` | — |
| `vector(name: str, dimensions: int) -> AsyncLabelBuilder` | — |
| `index(property: str, index_type: str | dict[str, Any]) -> AsyncLabelBuilder` | Add an index. |
| `unique(properties: str | builtins.list[str]) -> AsyncLabelBuilder` | Declare a UNIQUE constraint over one property or a list of properties. |
| `done() -> AsyncSchemaBuilder` | — |
| `async apply() -> None` | — |

---

## `AsyncQueryCursor`

Async streaming cursor for large result sets.

| Signature | Description |
|---|---|
| `columns: list[str]` *(property)* | — |
| `async fetch_one() -> Row | None` | — |
| `async fetch_many(n: int) -> list[Row]` | — |
| `async fetch_all() -> list[Row]` | — |
| `async close() -> None` | — |

---

## `AsyncRuleRegistry`

Async, durable facade for the database-level Locy rule registry.

| Signature | Description |
|---|---|
| `async register(program: str) -> None` | — |
| `async remove(name: str) -> bool` | — |
| `list() -> list[str]` | — |
| `get(name: str) -> RuleInfo | None` | — |
| `async clear() -> None` | — |
| `count() -> int` | — |

---

## `AsyncSchemaBuilder`

Async builder for defining database schema.

| Signature | Description |
|---|---|
| `current() -> dict[str, Any]` | — |
| `current_typed() -> Schema` | — |
| `label(name: str, *, description: str | None=None) -> AsyncLabelBuilder` | — |
| `edge_type(name: str, from_labels: list[str], to_labels: list[str], *, description: str | None=None) -> AsyncEdgeTypeBuilder` | — |
| `async apply() -> None` | — |

---

## `AsyncSession`

An async query session with scoped variables.

| Signature | Description |
|---|---|
| `params() -> Params` | — |
| `async query(cypher: str, params: dict[str, Any] | None=None) -> QueryResult` | — |
| `query_with(cypher: str) -> AsyncSessionQueryBuilder` | — |
| `async run(cypher: str) -> QueryResult` | — |
| `async locy(program: str, params: dict[str, Any] | None=None) -> LocyResult` | — |
| `locy_with(program: str) -> AsyncSessionLocyBuilder` | — |
| `rules() -> RuleRegistry` | — |
| `async compile_locy(program: str) -> CompiledProgram` | — |
| `async prepare(cypher: str) -> PreparedQuery` | — |
| `async prepare_locy(program: str) -> PreparedLocy` | — |
| `async tx(timeout: float | None=None) -> AsyncTransaction` | — |
| `async scratch() -> AsyncTransaction` | Begin a scratch transaction: like ``tx()``, but ``commit()`` is refused, so its writes are always discarded. |
| `tx_with() -> AsyncTransactionBuilder` | — |
| `fork(name: str) -> AsyncForkBuilder` | — |
| `fork_schema() -> AsyncForkSchemaBuilder` | — |
| `async is_forked() -> bool` | — |
| `async flush() -> None` | — |
| `async bulk_load_applied(load_id: str) -> bool` | Whether the bulk load ``load_id``, run through this session, reached its commit point. |
| `async pin_to_version(snapshot_id: str) -> None` | — |
| `async pin_to_timestamp(epoch_secs: float) -> None` | — |
| `async refresh() -> None` | — |
| `async is_pinned() -> bool` | — |
| `async add_hook(name: str, hook: Any) -> None` | — |
| `async remove_hook(name: str) -> bool` | — |
| `async list_hooks() -> list[str]` | — |
| `async clear_hooks() -> None` | — |
| `async watch() -> AsyncCommitStream` | — |
| `async watch_with() -> WatchBuilder` | — |
| `async cancel() -> None` | Cancel the statements in flight, without waiting for them; they raise ``UniCancelledError`` where they are awaited. |
| `async cancellation_token() -> CancellationToken` | — |
| `async id() -> str` | — |
| `async capabilities() -> SessionCapabilities` | — |
| `async metrics() -> SessionMetrics` | — |
| `set_plugin_id(plugin_id: str) -> None` | — |
| `set_plugin_version(version: str) -> None` | — |
| `async load_python_plugin(module_src: str, module_name: str, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | — |
| `async finalize_plugin(plugin_id: str, version: str | None=None, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | — |
| `scalar_fn(name: str, args: Any, returns: str, vectorized: bool=False, determinism: str='pure', null_handling: str='propagate') -> Callable[..., Any]` | Declare a scalar function of the plugin under construction. |
| `aggregate_fn(name: str, args: Any, returns: str, determinism: str='pure', null_handling: str='propagate') -> Callable[..., Any]` | Declare an aggregate of the plugin under construction. |
| `procedure(name: str, args: Any, yields: Any, mode: str='read', null_handling: str='user_handled') -> Callable[..., Any]` | Declare a procedure of the plugin under construction. |
| `async compile_locy_with_config(program: str, config: LocyConfig | dict[str, Any]) -> CompiledProgram` | — |
| `async build_fork_local_index(label: str, column: str, kind: str) -> None` | — |
| `async execute_with_retry(cypher: str) -> ExecuteResult` | — |
| `async replacement_scans_enabled() -> bool` | — |
| `async set_replacement_scans(enabled: bool) -> None` | — |

---

## `AsyncSessionLocyBuilder`

Async fluent builder for Locy evaluation on a session.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> AsyncSessionLocyBuilder` | — |
| `params(params: dict[str, Any]) -> AsyncSessionLocyBuilder` | — |
| `timeout(seconds: float) -> AsyncSessionLocyBuilder` | — |
| `max_iterations(n: int) -> AsyncSessionLocyBuilder` | — |
| `max_memory(bytes: int) -> AsyncSessionLocyBuilder` | — |
| `with_config(config: dict[str, Any] | LocyConfig) -> AsyncSessionLocyBuilder` | — |
| `cancellation_token(token: CancellationToken) -> AsyncSessionLocyBuilder` | — |
| `async run() -> LocyResult` | — |
| `async explain() -> LocyExplainOutput` | — |
| `async profile() -> tuple[LocyResult, LocyProfileOutput]` | — |

---

## `AsyncSessionQueryBuilder`

Async fluent builder for parameterized read queries on a session.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> AsyncSessionQueryBuilder` | — |
| `params(params: dict[str, Any]) -> AsyncSessionQueryBuilder` | — |
| `timeout(seconds: float) -> AsyncSessionQueryBuilder` | — |
| `max_memory(bytes: int) -> AsyncSessionQueryBuilder` | — |
| `cancellation_token(token: CancellationToken) -> AsyncSessionQueryBuilder` | — |
| `async fetch_all() -> QueryResult` | — |
| `async fetch_one() -> Row | None` | — |
| `async cursor() -> AsyncQueryCursor` | — |
| `async explain() -> ExplainOutput` | — |
| `async profile() -> tuple[QueryResult, ProfileOutput]` | — |

---

## `AsyncSessionTemplate`

A pre-configured async session factory.

| Signature | Description |
|---|---|
| `create() -> AsyncSession` | — |

---

## `AsyncSessionTemplateBuilder`

Async builder for pre-configured session templates.

| Signature | Description |
|---|---|
| `param(key: str, value: Any) -> AsyncSessionTemplateBuilder` | — |
| `rules(program: str) -> AsyncSessionTemplateBuilder` | — |
| `hook(name: str, hook: Any) -> AsyncSessionTemplateBuilder` | — |
| `query_timeout(seconds: float) -> AsyncSessionTemplateBuilder` | — |
| `transaction_timeout(seconds: float) -> AsyncSessionTemplateBuilder` | — |
| `build() -> AsyncSessionTemplate` | — |

---

## `AsyncStreamingAppender`

Async streaming data appender for a single label.

| Signature | Description |
|---|---|
| `async append(properties: dict[str, Any]) -> None` | Buffer one row, staging the buffer once it is full. |
| `async write_batch(batch: Any) -> None` | — |
| `async finish() -> BulkStats` | — |
| `async abort() -> None` | — |
| `buffered_count() -> int` | — |

---

## `AsyncTransaction`

An async database transaction with context manager support.

| Signature | Description |
|---|---|
| `async query(cypher: str, params: dict[str, Any] | None=None) -> QueryResult` | — |
| `query_with(cypher: str) -> AsyncTxQueryBuilder` | — |
| `async execute(cypher: str, params: dict[str, Any] | None=None) -> ExecuteResult` | — |
| `execute_with(cypher: str) -> AsyncTxExecuteBuilder` | — |
| `async locy(program: str, params: dict[str, Any] | None=None) -> LocyResult` | — |
| `locy_with(program: str) -> AsyncTxLocyBuilder` | — |
| `async apply(derived: DerivedFactSet, require_fresh: bool=True, max_version_gap: int | None=None) -> ApplyResult` | — |
| `apply_with(derived: DerivedFactSet) -> AsyncApplyBuilder` | — |
| `rules() -> RuleRegistry` | — |
| `async prepare(cypher: str) -> PreparedQuery` | — |
| `async prepare_locy(program: str) -> PreparedLocy` | — |
| `async commit() -> CommitResult` | — |
| `async rollback() -> None` | — |
| `async id() -> str` | — |
| `async started_at_version() -> int` | — |
| `async is_dirty() -> bool` | — |
| `async is_completed() -> bool` | — |
| `async cancel() -> None` | — |
| `async cancellation_token() -> CancellationToken` | — |
| `bulk_writer() -> AsyncTxBulkWriterBuilder` | — |
| `async appender(label: str) -> AsyncStreamingAppender` | — |
| `appender_builder(label: str) -> AsyncTxAppenderBuilder` | — |

---

## `AsyncTransactionBuilder`

Async builder for creating a transaction with options.

| Signature | Description |
|---|---|
| `timeout(seconds: float) -> AsyncTransactionBuilder` | — |
| `isolation(level: str) -> AsyncTransactionBuilder` | — |
| `async start() -> AsyncTransaction` | — |

---

## `AsyncTxAppenderBuilder`

Async builder for a StreamingAppender within a transaction.

| Signature | Description |
|---|---|
| `batch_size(size: int) -> AsyncTxAppenderBuilder` | — |
| `defer_vector_indexes(defer: bool) -> AsyncTxAppenderBuilder` | ``True``: the label's vector indexes are rebuilt by the background index worker after ``finish``; unset or ``False``: before ``finish`` returns. |
| `defer_scalar_indexes(defer: bool) -> AsyncTxAppenderBuilder` | As ``defer_vector_indexes``, for every non-vector index. |
| `max_buffer_size_bytes(size: int) -> AsyncTxAppenderBuilder` | — |
| `skip_before_triggers(skip: bool) -> AsyncTxAppenderBuilder` | — |
| `async build() -> AsyncStreamingAppender` | — |

---

## `AsyncTxBulkWriterBuilder`

Async builder for configuring bulk data loading within a transaction.

| Signature | Description |
|---|---|
| `defer_vector_indexes(defer: bool) -> AsyncTxBulkWriterBuilder` | ``True``: the loaded labels' vector, multi-vector and sparse-vector indexes are marked stale at commit and rebuilt by the background index worker. |
| `defer_scalar_indexes(defer: bool) -> AsyncTxBulkWriterBuilder` | As ``defer_vector_indexes``, for every non-vector index (scalar, full-text, JSON full-text, inverted). |
| `batch_size(size: int) -> AsyncTxBulkWriterBuilder` | — |
| `async_indexes(async_: bool) -> AsyncTxBulkWriterBuilder` | Rebuild indexes in the background after commit: the default for each index kind whose own ``defer_*_indexes`` flag is unset. |
| `validate_constraints(validate: bool) -> AsyncTxBulkWriterBuilder` | — |
| `max_buffer_size_bytes(size: int) -> AsyncTxBulkWriterBuilder` | — |
| `on_progress(callback: Callable[[BulkProgress], None]) -> AsyncTxBulkWriterBuilder` | Call ``callback`` as the load progresses, from inside the insert or commit. |
| `skip_before_triggers(skip: bool) -> AsyncTxBulkWriterBuilder` | — |
| `async build() -> AsyncBulkWriter` | — |

---

## `AsyncTxExecuteBuilder`

Async fluent builder for mutations within a transaction.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> AsyncTxExecuteBuilder` | — |
| `timeout(seconds: float) -> AsyncTxExecuteBuilder` | — |
| `max_memory(bytes: int) -> AsyncTxExecuteBuilder` | — |
| `cancellation_token(token: CancellationToken) -> AsyncTxExecuteBuilder` | — |
| `async run() -> ExecuteResult` | — |
| `async profile() -> tuple[ExecuteResult, ProfileOutput]` | — |
| `params(params: dict[str, Any]) -> AsyncTxExecuteBuilder` | — |

---

## `AsyncTxLocyBuilder`

Async fluent builder for Locy evaluation within a transaction.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> AsyncTxLocyBuilder` | — |
| `timeout(seconds: float) -> AsyncTxLocyBuilder` | — |
| `max_iterations(n: int) -> AsyncTxLocyBuilder` | — |
| `max_memory(bytes: int) -> AsyncTxLocyBuilder` | — |
| `with_config(config: dict[str, Any] | LocyConfig) -> AsyncTxLocyBuilder` | — |
| `cancellation_token(token: CancellationToken) -> AsyncTxLocyBuilder` | — |
| `async run() -> LocyResult` | — |
| `async profile() -> tuple[LocyResult, LocyProfileOutput]` | — |
| `params(params: dict[str, Any]) -> AsyncTxLocyBuilder` | — |

---

## `AsyncTxQueryBuilder`

Async fluent builder for read queries within a transaction.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> AsyncTxQueryBuilder` | — |
| `timeout(seconds: float) -> AsyncTxQueryBuilder` | — |
| `max_memory(bytes: int) -> AsyncTxQueryBuilder` | — |
| `cancellation_token(token: CancellationToken) -> AsyncTxQueryBuilder` | — |
| `async profile() -> tuple[QueryResult, ProfileOutput]` | — |
| `async fetch_all() -> QueryResult` | — |
| `async fetch_one() -> Row | None` | — |
| `async execute() -> ExecuteResult` | — |
| `async cursor() -> AsyncQueryCursor` | — |

---

## `AsyncUni`

The main asynchronous Uni database interface.

| Signature | Description |
|---|---|
| `async open(path: str) -> AsyncUni` *(static)* | — |
| `async temporary() -> AsyncUni` *(static)* | — |
| `async create(path: str) -> AsyncUni` *(static)* | — |
| `async open_existing(path: str) -> AsyncUni` *(static)* | — |
| `async in_memory() -> AsyncUni` *(static)* | — |
| `builder() -> AsyncUniBuilder` *(static)* | — |
| `session() -> AsyncSession` | — |
| `session_template() -> AsyncSessionTemplateBuilder` | — |
| `async load_rhai_plugin(script: str, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | — |
| `async load_wasm_component(wasm_bytes: bytes, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | Not in the published wheels: build from source with `--features wasm-plugins`. |
| `async load_wasm_extism(wasm_bytes: bytes, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | Not in the published wheels: build from source with `--features extism-plugins`. |
| `async plugins() -> list[tuple[str, int, str]]` | Installed plugins in install order, as ``(plugin_id, generation, state)``. |
| `async remove_plugin(plugin_id: str) -> None` | Unload the installed plugin ``plugin_id``. |
| `schema() -> AsyncSchemaBuilder` | — |
| `async label_exists(name: str) -> bool` | — |
| `async edge_type_exists(name: str) -> bool` | — |
| `async list_labels() -> list[str]` | — |
| `async list_edge_types() -> list[str]` | — |
| `async get_label_info(name: str) -> LabelInfo | None` | — |
| `async get_edge_type_info(name: str) -> EdgeTypeInfo | None` | — |
| `async load_schema(path: str) -> None` | — |
| `async save_schema(path: str) -> None` | — |
| `async bulk_load_applied(load_id: str) -> bool` | Whether the bulk load ``load_id`` reached its commit point. |
| `rules() -> AsyncRuleRegistry` | — |
| `xervo() -> AsyncXervo` | — |
| `compaction() -> AsyncCompaction` | — |
| `indexes() -> AsyncIndexes` | — |
| `uri: str` *(property)* | — |
| `async flush() -> None` | — |
| `async create_snapshot(name: str) -> str` | — |
| `async list_snapshots() -> list[SnapshotInfo]` | — |
| `async restore_snapshot(snapshot_id: str) -> None` | — |
| `async delete_snapshot(snapshot_id: str) -> None` | — |
| `async list_forks() -> list[ForkInfo]` | — |
| `async fork_info(name: str) -> ForkInfo | None` | — |
| `async check_forks(name: str | None=None) -> list[ForkCheck]` | Check that forks find the files they inherited. |
| `async drop_fork(name: str) -> None` | — |
| `async drop_fork_cascade(name: str) -> None` | — |
| `async tag_fork(fork_name: str, tag: str) -> None` | — |
| `async untag_fork(fork_name: str, tag: str) -> None` | — |
| `async list_fork_tags(fork_name: str) -> list[str]` | — |
| `async diff_fork_primary(fork_name: str) -> ForkDiff` | — |
| `async diff_forks(a: str, b: str) -> ForkDiff` | — |
| `async promote_from_fork(fork_name: str, patterns: list[PromotePattern]) -> PromoteReport` | — |
| `async promote_from_fork_with_options(fork_name: str, patterns: list[PromotePattern], options: PromoteOptions) -> PromoteReport` | — |
| `metrics() -> DatabaseMetrics` | — |
| `config() -> dict[str, Any]` | — |
| `write_lease() -> WriteLease | None` | — |
| `async shutdown() -> None` | — |
| `recovery_trigger_skips() -> list[dict[str, Any]]` | Triggers that did not fire for the commits this open recovered from the WAL. |
| `background_task_count() -> int` | — |
| `async load_python_plugin(module_src: str, module_name: str, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | — |

---

## `AsyncUniBuilder`

Async builder for creating and configuring an AsyncUni instance.

| Signature | Description |
|---|---|
| `open(path: str) -> AsyncUniBuilder` *(static)* | — |
| `open_existing(path: str) -> AsyncUniBuilder` *(static)* | — |
| `create(path: str) -> AsyncUniBuilder` *(static)* | — |
| `temporary() -> AsyncUniBuilder` *(static)* | — |
| `in_memory() -> AsyncUniBuilder` *(static)* | — |
| `hybrid(local_path: str, remote_url: str) -> AsyncUniBuilder` | — |
| `cache_size(bytes: int) -> AsyncUniBuilder` | — |
| `parallelism(n: int) -> AsyncUniBuilder` | — |
| `schema_file(path: str) -> AsyncUniBuilder` | — |
| `xervo_catalog_from_str(json: str) -> AsyncUniBuilder` | — |
| `xervo_catalog_from_file(path: str) -> AsyncUniBuilder` | — |
| `xervo_runtime(runtime: ModelRuntime) -> AsyncUniBuilder` | — |
| `cloud_config(config: dict[str, Any]) -> AsyncUniBuilder` | — |
| `storage_options(options: dict[str, str]) -> AsyncUniBuilder` | — |
| `config(config: dict[str, Any]) -> AsyncUniBuilder` | — |
| `batch_size(size: int) -> AsyncUniBuilder` | — |
| `wal_enabled(enabled: bool) -> AsyncUniBuilder` | — |
| `read_only() -> AsyncUniBuilder` | — |
| `set_aside_stale_wal() -> AsyncUniBuilder` | — |
| `skip_invalid_locy_rules(skip: bool) -> AsyncUniBuilder` | — |
| `write_lease(lease: WriteLease) -> AsyncUniBuilder` | — |
| `strict_schema(enabled: bool) -> AsyncUniBuilder` | — |
| `max_forks(cap: int | None) -> AsyncUniBuilder` | — |
| `fork_default_ttl(ttl: timedelta | None) -> AsyncUniBuilder` | — |
| `fork_sweeper_interval(interval: timedelta) -> AsyncUniBuilder` | — |
| `disable_fork_sweeper(disabled: bool) -> AsyncUniBuilder` | — |
| `async build() -> AsyncUni` | — |

---

## `AsyncXervo`

Async facade for embedding and text generation.

| Signature | Description |
|---|---|
| `is_available() -> bool` | — |
| `raw_runtime() -> ModelRuntime | None` | — |
| `async prefetch(aliases: list[str]) -> None` | — |
| `async prefetch_all() -> None` | — |
| `async embed(alias: str, texts: list[str]) -> list[list[float]]` | — |
| `async generate(alias: str, messages: list[Message | dict[str, Any]], max_tokens: int | None=None, temperature: float | None=None, top_p: float | None=None) -> GenerationResult` | — |
| `async generate_text(alias: str, prompt: str, max_tokens: int | None=None, temperature: float | None=None, top_p: float | None=None) -> GenerationResult` | — |
| `async extract_facts(input: str | list[str] | list[dict[str, str]], *, alias: str | None=None, relations: list[str | dict[str, str | None]] | None=None, entity_types: list[str | dict[str, str | None]] | None=None, schema: str | dict[str, list[str]] | None=None, top_per_pair: int | None=None, rel_offsets: dict[str, float] | None=None) -> list[ExtractedFact]` | Extract facts with a kniv v7 model (the rows of ``uni.nlp.extract``). |
| `async extract_entities(input: str | list[str] | list[dict[str, str]], *, alias: str | None=None, entity_types: list[str | dict[str, str | None]] | None=None, schema: str | dict[str, list[str]] | None=None) -> list[ExtractedEntity]` | Extract typed entities with a kniv v7 model (the rows of ``uni.nlp.entities``). |
| `async analyze_words(input: str | list[str] | list[dict[str, str]], *, alias: str | None=None) -> list[AnalyzedWord]` | Analyse text word by word with a kniv v7 model (the rows of ``uni.nlp.words``). |
| `async analyze_sentences(input: str | list[str] | list[dict[str, str]], *, alias: str | None=None) -> list[AnalyzedSentence]` | Analyse text sentence by sentence with a kniv v7 model (the rows of ``uni.nlp.sentences``). |

---

## `Btic`

Bitemporal interval `[lo, hi)` (ms since epoch) with granularity/certainty.

| Signature | Description |
|---|---|
| `Btic(literal: str)` *(constructor)* | — |
| `from_raw(lo: int, hi: int, meta: int) -> Btic` *(static)* | — |
| `lo: int` *(property)* | — |
| `hi: int` *(property)* | — |
| `meta: int` *(property)* | — |
| `lo_granularity: str` *(property)* | — |
| `hi_granularity: str` *(property)* | — |
| `lo_certainty: str` *(property)* | — |
| `hi_certainty: str` *(property)* | — |
| `duration_ms: int | None` *(property)* | — |
| `is_instant: bool` *(property)* | — |
| `is_unbounded: bool` *(property)* | — |
| `is_finite: bool` *(property)* | — |
| `contains_point(point_ms: int) -> bool` | — |
| `overlaps(other: Btic) -> bool` | — |
| `contains(other: Btic) -> bool` | — |
| `before(other: Btic) -> bool` | — |
| `after(other: Btic) -> bool` | — |
| `meets(other: Btic) -> bool` | — |
| `adjacent(other: Btic) -> bool` | — |
| `disjoint(other: Btic) -> bool` | — |
| `intersection(other: Btic) -> Btic | None` | — |
| `span(other: Btic) -> Btic` | — |
| `gap(other: Btic) -> Btic | None` | — |

---

## `BulkProgress`

Progress callback data during bulk loading.

**Attributes**

| Name | Type |
|---|---|
| `phase` | `str` |
| `rows_processed` | `int` |
| `total_rows` | `int | None` |
| `current_label` | `str | None` |
| `elapsed_secs` | `float` |

---

## `BulkStats`

Statistics from a bulk loading operation.

**Attributes**

| Name | Type |
|---|---|
| `vertices_inserted` | `int` |
| `edges_inserted` | `int` |
| `indexes_rebuilt` | `int` |
| `duration_secs` | `float` |
| `index_build_duration_secs` | `float` |
| `index_task_ids` | `list[str]` |
| `indexes_pending` | `bool` |
| `load_id` | `str` |
| `warnings` | `list[str]` |

---

## `BulkWriter`

High-performance bulk data loader.

| Signature | Description |
|---|---|
| `load_id: str` *(property)* | The load's id; still readable after ``commit`` or ``abort``. |
| `insert_vertices(label: str, vertices: list[dict[str, Any]]) -> list[int]` | Stage ``vertices`` of ``label``; returns their vertex ids. |
| `insert_edges(edge_type: str, edges: list[tuple[int, int, dict[str, Any]]]) -> None` | — |
| `stats() -> BulkStats` | — |
| `touched_labels() -> list[str]` | — |
| `touched_edge_types() -> list[str]` | — |
| `commit() -> BulkStats` | — |
| `abort() -> None` | — |
| `__enter__() -> BulkWriter` | — |
| `__exit__(exc_type: type[BaseException] | None=None, exc_val: BaseException | None=None, exc_tb: Any=None) -> bool` | — |

---

## `CalendarDuration`

A duration with months, or one too long for a ``timedelta``.

| Signature | Description |
|---|---|
| `CalendarDuration(*, years: int=0, months: int=0, weeks: int=0, days: int=0, hours: int=0, minutes: int=0, seconds: int=0, nanoseconds: int=0)` *(constructor)* | — |
| `of(value: str | timedelta | CalendarDuration) -> Self` *(class method)* | — |
| `fromisoformat(duration_string: str, /) -> Self` *(class method)* | — |
| `isoformat() -> str` | — |
| `months: int` *(property)* | — |
| `days: int` *(property)* | — |
| `seconds: int` *(property)* | — |
| `nanoseconds: int` *(property)* | — |
| `parts: DurationParts` *(property)* | — |

---

## `Calibrator`

Probability calibration function (e.g.

| Signature | Description |
|---|---|
| `method: str` *(property)* | — |
| `apply(raw: float) -> float` | — |
| `apply_batch(raws: list[float]) -> list[float]` | — |

---

## `CancellationToken`

A cooperative cancellation token for long-running operations.

| Signature | Description |
|---|---|
| `cancel() -> None` | — |
| `is_cancelled() -> bool` | — |

---

## `CommitHookContext`

Context passed to session hooks before/after transaction commit.

**Attributes**

| Name | Type |
|---|---|
| `session_id` | `str` |
| `tx_id` | `str` |
| `mutation_count` | `int` |

---

## `CommitNotification`

A commit notification describing the effects of a committed transaction.

**Attributes**

| Name | Type |
|---|---|
| `version` | `int` |
| `mutation_count` | `int` |
| `labels_affected` | `list[str]` |
| `edge_types_affected` | `list[str]` |
| `rules_promoted` | `int` |
| `timestamp` | `str` |
| `tx_id` | `str` |
| `session_id` | `str` |
| `causal_version` | `int` |
| `dropped_before` | `int` |
| `redacted` | `bool` |

---

## `CommitResult`

Result of committing a transaction.

| Signature | Description |
|---|---|
| `version_gap() -> int` | — |

**Attributes**

| Name | Type |
|---|---|
| `mutations_committed` | `int` |
| `rules_promoted` | `int` |
| `version` | `int` |
| `started_at_version` | `int` |
| `wal_lsn` | `int` |
| `duration_secs` | `float` |
| `rule_promotion_errors` | `list[RulePromotionError]` |

---

## `CommitStream`

A synchronous iterator over commit notifications.

| Signature | Description |
|---|---|
| `close() -> None` | — |
| `__enter__() -> CommitStream` | — |
| `__exit__(exc_type: type[BaseException] | None=None, exc_val: BaseException | None=None, exc_tb: Any=None) -> bool` | — |

---

## `Compaction`

Facade for compaction operations (sync).

| Signature | Description |
|---|---|
| `compact(name: str) -> CompactionStats` | — |
| `wait() -> None` | — |

---

## `CompactionStats`

What a compaction operation actually did.

**Attributes**

| Name | Type |
|---|---|
| `tables_optimized` | `int` |
| `fragments_removed` | `int` |
| `fragments_added` | `int` |
| `files_removed` | `int` |
| `files_added` | `int` |
| `bytes_reclaimed` | `int` |
| `duration_secs` | `float` |
| `semantic_passes` | `int` |
| `crdt_merges` | `int` |

---

## `CompiledProgram`

A compiled Locy program ready for evaluation.

| Signature | Description |
|---|---|
| `num_strata: int` *(property)* | — |
| `num_rules: int` *(property)* | — |
| `rule_names: list[str]` *(property)* | — |

---

## `ConflictPolicy`

How a baseline-aware promote resolves concurrent divergent edits.

**Members**

`ConflictPolicy.Skip`, `ConflictPolicy.Overwrite`

---

## `ConstraintInfo`

Information about a constraint.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `constraint_type` | `str` |
| `properties` | `list[str]` |
| `enabled` | `bool` |

---

## `CrdtType`

CRDT type for conflict-free replicated data.

| Signature | Description |
|---|---|
| `G_COUNTER() -> CrdtType` *(static)* | — |
| `G_SET() -> CrdtType` *(static)* | — |
| `OR_SET() -> CrdtType` *(static)* | — |
| `LWW_REGISTER() -> CrdtType` *(static)* | — |
| `LWW_MAP() -> CrdtType` *(static)* | — |
| `RGA() -> CrdtType` *(static)* | — |
| `VECTOR_CLOCK() -> CrdtType` *(static)* | — |
| `VC_REGISTER() -> CrdtType` *(static)* | — |

---

## `CypherCommandResult`

Result from a Locy CYPHER command.

| Signature | Description |
|---|---|
| `command_type: str` *(property)* | — |
| `rows: list[dict[str, Any]]` *(property)* | — |
| `__getitem__(key: str) -> Any` | — |

---

## `DataType`

Data type for schema property definitions.

| Signature | Description |
|---|---|
| `STRING() -> DataType` *(static)* | — |
| `INT32() -> DataType` *(static)* | — |
| `INT64() -> DataType` *(static)* | — |
| `FLOAT32() -> DataType` *(static)* | — |
| `FLOAT64() -> DataType` *(static)* | — |
| `BOOL() -> DataType` *(static)* | — |
| `TIMESTAMP() -> DataType` *(static)* | — |
| `DATE() -> DataType` *(static)* | — |
| `TIME() -> DataType` *(static)* | — |
| `DATETIME() -> DataType` *(static)* | — |
| `DURATION() -> DataType` *(static)* | — |
| `JSON() -> DataType` *(static)* | — |
| `BTIC() -> DataType` *(static)* | — |
| `BYTES() -> DataType` *(static)* | — |
| `vector(dimensions: int) -> DataType` *(static)* | — |
| `sparse_vector(dimensions: int) -> DataType` *(static)* | — |
| `list(element_type: DataType) -> DataType` *(static)* | — |
| `map(key_type: DataType, value_type: DataType) -> DataType` *(static)* | — |
| `crdt(crdt_type: CrdtType) -> DataType` *(static)* | — |

---

## `DatabaseMetrics`

Database-wide metrics snapshot.

**Attributes**

| Name | Type |
|---|---|
| `l0_mutation_count` | `int` |
| `l0_estimated_size_bytes` | `int` |
| `schema_version` | `int` |
| `uptime_secs` | `float` |
| `active_sessions` | `int` |
| `l1_run_count` | `int` |
| `write_throttle_pressure` | `float` |
| `write_throttle_waits` | `int` |
| `write_throttle_wait_time_secs` | `float` |
| `writes_stalled` | `int` |
| `compaction_in_progress` | `bool` |
| `wal_size_bytes` | `int` |
| `wal_lsn` | `int` |
| `total_queries` | `int` |
| `total_commits` | `int` |
| `storage_metadata_cache_bytes` | `int` |
| `storage_index_cache_bytes` | `int` |
| `adjacency_cache_bytes` | `int` |
| `adjacency_cache_max_bytes` | `int` |
| `adjacency_cache_evictions` | `int` |
| `adjacency_cache_warms` | `int` |
| `adjacency_cache_oversize_admissions` | `int` |
| `adjacency_overlay_bytes` | `int` |
| `adjacency_shadow_bytes` | `int` |
| `property_cache_bytes` | `int` |

---

## `DateTime` — extends `datetime`

A ``datetime.datetime`` with nanoseconds.

| Signature | Description |
|---|---|
| `DateTime(year: int, month: int, day: int, hour: int=0, minute: int=0, second: int=0, microsecond: int=0, tzinfo: tzinfo | None=None, *, nanosecond: int=0, fold: int=0)` *(constructor)* | — |
| `of(value: str | datetime) -> Self` *(class method)* | — |
| `fromisoformat(date_string: str, /) -> Self` *(class method)* | — |
| `nanosecond: int` *(property)* | — |
| `replace(*args: Any, nanosecond: int | None=None, **changes: Any) -> Self` | — |
| `time() -> Time` | — |
| `timetz() -> Time` | — |
| `combine(date: _Date, time: _Time, tzinfo: tzinfo | Literal[True] | None=True) -> Self` *(class method)* | — |

---

## `DeriveCommandResult`

Result from a Locy DERIVE command.

| Signature | Description |
|---|---|
| `command_type: str` *(property)* | — |
| `__getitem__(key: str) -> Any` | — |

**Attributes**

| Name | Type |
|---|---|
| `affected` | `int` |

---

## `DerivedFactSet`

Opaque wrapper around a Locy-derived fact set.

| Signature | Description |
|---|---|
| `evaluated_at_version: int` *(property)* | — |
| `vertex_count: int` *(property)* | — |
| `edge_count: int` *(property)* | — |
| `fact_count: int` *(property)* | — |
| `vertices: dict[str, list[dict[str, Any]]]` *(property)* | — |
| `edges: list[dict[str, Any]]` *(property)* | — |
| `is_empty() -> bool` | — |

---

## `DiffEdge`

An edge row from one side of a fork diff.

**Attributes**

| Name | Type |
|---|---|
| `edge_type` | `str` |
| `edge_uid` | `str` |
| `src_uid` | `str` |
| `dst_uid` | `str` |
| `properties` | `dict[str, Any]` |

---

## `DiffVertex`

A vertex row from one side of a fork diff.

**Attributes**

| Name | Type |
|---|---|
| `label` | `str` |
| `uid` | `str` |
| `vid` | `int | None` |
| `properties` | `dict[str, Any]` |

---

## `Duration` — extends `timedelta`

A ``timedelta`` that keeps nanoseconds, and its days apart from its hours.

| Signature | Description |
|---|---|
| `Duration(days: float=0, seconds: float=0, microseconds: float=0, milliseconds: float=0, minutes: float=0, hours: float=0, weeks: float=0, *, nanoseconds: float=0)` *(constructor)* | — |
| `of(value: str | timedelta) -> Self` *(class method)* | — |
| `fromisoformat(duration_string: str, /) -> Self` *(class method)* | — |
| `isoformat() -> str` | — |
| `parts: DurationParts` *(property)* | — |
| `nanoseconds: int` *(property)* | — |

---

## `DurationParts` — extends `NamedTuple`

The counts a duration was written with, each on its own.

**Attributes**

| Name | Type |
|---|---|
| `months` | `int` |
| `days` | `int` |
| `seconds` | `int` |
| `nanoseconds` | `int` |

---

## `Edge`

A graph edge (relationship) returned from a Cypher query.

| Signature | Description |
|---|---|
| `id: Eid` *(property)* | — |
| `element_id: Eid` *(property)* | — |
| `type: str` *(property)* | — |
| `start_id: Vid` *(property)* | — |
| `end_id: Vid` *(property)* | — |
| `properties: dict[str, Any]` *(property)* | — |
| `get(key: str, default: Any=None) -> Any` | — |
| `keys() -> list[str]` | — |
| `values() -> list[Any]` | — |
| `items() -> list[tuple[str, Any]]` | — |
| `__getitem__(key: str) -> Any` | — |

---

## `EdgeDiff`

The edge side of a `ForkDiff`.

| Signature | Description |
|---|---|
| `is_empty() -> bool` | — |
| `total_rows() -> int` | — |

**Attributes**

| Name | Type |
|---|---|
| `added` | `list[DiffEdge]` |
| `deleted` | `list[DiffEdge]` |
| `changed` | `list[EdgePropertyChange]` |

---

## `EdgePropertyChange`

An edge's property changes, paired by inherited EID under shared lineage.

**Attributes**

| Name | Type |
|---|---|
| `edge_type` | `str` |
| `eid` | `int` |
| `src_uid` | `str` |
| `dst_uid` | `str` |
| `after_src_uid` | `str` |
| `after_dst_uid` | `str` |
| `changes` | `list[PropertyChange]` |

---

## `EdgeTypeBuilder`

Builder for defining an edge type.

| Signature | Description |
|---|---|
| `property(name: str, data_type: str | DataType, *, description: str | None=None) -> EdgeTypeBuilder` | Declare a NOT NULL property of the edge type. |
| `property_nullable(name: str, data_type: str | DataType, *, description: str | None=None) -> EdgeTypeBuilder` | — |
| `unique(properties: str | builtins.list[str]) -> EdgeTypeBuilder` | Declare a UNIQUE constraint over one property or a list of properties. |
| `done() -> SchemaBuilder` | — |
| `apply() -> None` | — |

---

## `EdgeTypeInfo`

Information about an edge type.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `count` | `int` |
| `source_labels` | `list[str]` |
| `target_labels` | `list[str]` |
| `properties` | `list[PropertyInfo]` |
| `indexes` | `list[IndexInfo]` |
| `constraints` | `list[ConstraintInfo]` |
| `description` | `str | None` |

---

## `Eid`

Edge identifier (64-bit sequential ID).

| Signature | Description |
|---|---|
| `Eid(id: int)` *(constructor)* | — |
| `as_int() -> int` | — |

---

## `ExecuteResult`

Result of a ``transaction.execute()`` call.

**Attributes**

| Name | Type |
|---|---|
| `affected_rows` | `int` |
| `nodes_created` | `int` |
| `nodes_deleted` | `int` |
| `relationships_created` | `int` |
| `relationships_deleted` | `int` |
| `properties_set` | `int` |
| `properties_removed` | `int` |
| `labels_added` | `int` |
| `labels_removed` | `int` |
| `metrics` | `dict[str, Any]` |

---

## `ExplainCommandResult`

Result from a Locy EXPLAIN command.

| Signature | Description |
|---|---|
| `command_type: str` *(property)* | — |
| `tree: Any` *(property)* | — |
| `__getitem__(key: str) -> Any` | — |

---

## `ExplainOutput`

Typed output from ``session.query_with(cypher).explain()``.

**Attributes**

| Name | Type |
|---|---|
| `plan_text` | `str` |
| `warnings` | `list[str]` |
| `cost_estimates` | `Any` |
| `index_usage` | `Any` |
| `suggestions` | `Any` |

---

## `ExtractedEntity`

One entity from ``Xervo.extract_entities``: the rows of ``uni.nlp.entities``.

**Attributes**

| Name | Type |
|---|---|
| `doc` | `int` |
| `window` | `int` |
| `entity` | `int` |
| `text` | `str` |
| `entity_type` | `str` |
| `speaker` | `bool` |
| `mentions` | `list[str]` |
| `mention_starts` | `list[int | None]` |
| `mention_ends` | `list[int | None]` |
| `mention_turns` | `list[int | None]` |
| `model_alias` | `str` |
| `model_id` | `str` |

---

## `ExtractedFact`

One fact from ``Xervo.extract_facts``: the rows of ``uni.nlp.extract``.

**Attributes**

| Name | Type |
|---|---|
| `doc` | `int` |
| `window` | `int` |
| `head` | `int` |
| `head_text` | `str` |
| `head_type` | `str` |
| `head_speaker` | `bool` |
| `head_start` | `int | None` |
| `head_end` | `int | None` |
| `head_turn` | `int | None` |
| `relation` | `str` |
| `tail` | `int` |
| `tail_text` | `str` |
| `tail_type` | `str` |
| `tail_speaker` | `bool` |
| `tail_start` | `int | None` |
| `tail_end` | `int | None` |
| `tail_turn` | `int | None` |
| `polarity` | `str` |
| `modality` | `str` |
| `holder` | `int | None` |
| `time` | `int | None` |
| `margin` | `float` |
| `confidence` | `float` |
| `model_alias` | `str` |
| `model_id` | `str` |

---

## `ForkBuilder`

Sync builder returned by `Session.fork(name)`.

| Signature | Description |
|---|---|
| `new_() -> ForkBuilder` | Require fresh creation; errors with `UniForkAlreadyExistsError`. |
| `ttl(ttl: timedelta) -> ForkBuilder` | Stamp a wall-clock TTL on the fork. |
| `build() -> Session` | Drive the open-or-create flow and return a forked Session. |

---

## `ForkCheck`

What `check_forks` found for one fork.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `state` | `Literal['sound', 'at_risk', 'damaged', 'moved', 'copied']` |
| `tables` | `list[ForkTableCheck]` |

---

## `ForkDiff`

Structural delta between two fork views, or a fork and primary.

| Signature | Description |
|---|---|
| `is_empty() -> bool` | — |
| `total_rows() -> int` | — |
| `invert() -> ForkDiff` | — |

**Attributes**

| Name | Type |
|---|---|
| `vertices` | `VertexDiff` |
| `edges` | `EdgeDiff` |

---

## `ForkId`

Stable ULID-backed identifier for a fork.

| Signature | Description |
|---|---|
| `parse(s: str) -> ForkId` *(static)* | — |

---

## `ForkInfo`

Registry record for a single fork.

**Attributes**

| Name | Type |
|---|---|
| `id` | `ForkId` |
| `name` | `str` |
| `parent_fork_id` | `ForkId | None` |
| `parent_snapshot_id` | `str` |
| `created_at` | `datetime` |
| `ttl_expires_at` | `datetime | None` |
| `schema_version_at_creation` | `int` |
| `datasets` | `dict[str, str]` |
| `status` | `ForkStatus` |

---

## `ForkSchemaBuilder`

Sync builder returned by `Session.fork_schema()`.

| Signature | Description |
|---|---|
| `label(name: str, description: str | None=None) -> ForkSchemaBuilder` | — |
| `edge_type(name: str, from_labels: list[str], to_labels: list[str], description: str | None=None) -> ForkSchemaBuilder` | — |
| `apply() -> None` | — |

---

## `ForkStatus`

Lifecycle status of a fork in the registry.

**Members**

`ForkStatus.Pending`, `ForkStatus.Active`, `ForkStatus.Tombstoned`, `ForkStatus.Unknown`

---

## `ForkTableCheck`

What `check_forks` found for one table of a fork.

**Attributes**

| Name | Type |
|---|---|
| `table` | `str` |
| `state` | `Literal['sound', 'at_risk', 'damaged', 'moved', 'copied']` |
| `base` | `str` |
| `pinned` | `bool` |
| `missing_data` | `int` |
| `missing_deletions` | `int` |
| `missing_indexes` | `list[str]` |
| `example` | `str | None` |

---

## `GenerationResult`

Result of a Xervo generation call.

**Attributes**

| Name | Type |
|---|---|
| `text` | `str` |
| `usage` | `TokenUsage | None` |

---

## `HookContext`

What a session's query hooks are told of a statement.

**Attributes**

| Name | Type |
|---|---|
| `session_id` | `str` |
| `query_text` | `str` |
| `query_type` | `str` |
| `params` | `dict[str, Any]` |
| `outcome` | `str | None` |

---

## `IndexDefinitionInfo`

Definition of an index in the schema.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `index_type` | `str` |
| `label` | `str` |
| `properties` | `list[str]` |
| `state` | `str` |

---

## `IndexInfo`

Information about an index.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `index_type` | `str` |
| `properties` | `list[str]` |
| `status` | `str` |

---

## `IndexRebuildTaskInfo`

Status of a background index rebuild task.

**Attributes**

| Name | Type |
|---|---|
| `id` | `str` |
| `label` | `str` |
| `status` | `str` |
| `created_at` | `str` |
| `started_at` | `str | None` |
| `completed_at` | `str | None` |
| `error` | `str | None` |
| `retry_count` | `int` |

---

## `Indexes`

Facade for index management (sync).

| Signature | Description |
|---|---|
| `list(label: str | None=None) -> builtins.list[IndexDefinitionInfo]` | — |
| `rebuild(label: str, background: bool=False) -> str | None` | — |
| `rebuild_status() -> builtins.list[IndexRebuildTaskInfo]` | — |
| `retry_failed() -> builtins.list[str]` | — |

---

## `LabelBuilder`

Builder for defining a vertex label.

| Signature | Description |
|---|---|
| `property(name: str, data_type: str | DataType, *, description: str | None=None) -> LabelBuilder` | — |
| `property_nullable(name: str, data_type: str | DataType, *, description: str | None=None) -> LabelBuilder` | — |
| `vector(name: str, dimensions: int) -> LabelBuilder` | — |
| `index(property: str, index_type: str | dict[str, Any]) -> LabelBuilder` | Add an index. |
| `unique(properties: str | builtins.list[str]) -> LabelBuilder` | Declare a UNIQUE constraint over one property or a list of properties. |
| `done() -> SchemaBuilder` | — |
| `apply() -> None` | — |

---

## `LabelInfo`

Information about a vertex label.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `count` | `int` |
| `properties` | `list[PropertyInfo]` |
| `indexes` | `list[IndexInfo]` |
| `constraints` | `list[ConstraintInfo]` |
| `description` | `str | None` |

---

## `LocyConfig`

Configuration for Locy program evaluation.

| Signature | Description |
|---|---|
| `LocyConfig(max_iterations: int | None=None, timeout_secs: float | None=None, allow_partial: bool | None=None, max_explain_depth: int | None=None, max_slg_depth: int | None=None, max_abduce_candidates: int | None=None, max_abduce_results: int | None=None, max_derived_bytes: int | None=None, deterministic_best_by: bool | None=None, strict_probability_domain: bool | None=None, probability_epsilon: float | None=None, exact_probability: bool | None=None, max_bdd_variables: int | None=None, top_k_proofs: int | None=None, goal_directed: str | None=None, semiring: str | dict[str, int] | None=None, neural_predicates_preview: bool | None=None, classifier_cache_max: int | None=None, returned_rules: str | list[str] | None=None)` *(constructor)* | — |
| `max_iterations: int` *(property)* | — |
| `timeout_secs: float | None` *(property)* | — |
| `allow_partial: bool` *(property)* | — |
| `max_explain_depth: int` *(property)* | — |
| `max_slg_depth: int` *(property)* | — |
| `max_abduce_candidates: int` *(property)* | — |
| `max_abduce_results: int` *(property)* | — |
| `max_derived_bytes: int` *(property)* | — |
| `deterministic_best_by: bool` *(property)* | — |
| `strict_probability_domain: bool` *(property)* | — |
| `probability_epsilon: float` *(property)* | — |
| `exact_probability: bool` *(property)* | — |
| `max_bdd_variables: int` *(property)* | — |
| `top_k_proofs: int` *(property)* | — |
| `goal_directed: Literal['auto', 'off', 'on', 'shadow']` *(property)* | — |
| `returned_rules: Literal['all', 'none'] | list[str]` *(property)* | — |
| `classifier_aliases() -> list[str]` | — |
| `register_classifier(alias: str, callable: Callable[..., Any], calibrator: Calibrator | None=None) -> None` | — |
| `semiring: str | dict[str, int]` *(property)* | — |
| `neural_predicates_preview: bool` *(property)* | — |
| `classifier_cache_max: int` *(property)* | — |

---

## `LocyExplainOutput`

Typed output from ``session.locy_with(program).explain()``.

**Attributes**

| Name | Type |
|---|---|
| `plan_text` | `str` |
| `strata_count` | `int` |
| `rule_names` | `list[str]` |
| `has_recursive_strata` | `bool` |
| `warnings` | `list[str]` |
| `command_count` | `int` |

---

## `LocyProfileOutput`

Structured execution profile from ``session.locy_with(...).profile()``.

**Attributes**

| Name | Type |
|---|---|
| `total_time_ms` | `float` |
| `peak_memory_bytes` | `int` |
| `plan_text` | `str` |
| `strata` | `list[dict[str, Any]]` |
| `phases` | `list[dict[str, Any]]` |
| `commands` | `list[dict[str, Any]]` |

---

## `LocyResult`

Result of a Locy program evaluation.

| Signature | Description |
|---|---|
| `derived: dict[str, list[dict[str, Any]]]` *(property)* | Every rule's facts, as they stood before the program's first command. |
| `async derived_async() -> dict[str, list[dict[str, Any]]]` | ``derived``, without blocking the event loop. |
| `has_warning(code: str) -> bool` | Whether a runtime warning with this snake_case ``code`` was emitted. |
| `warnings_list() -> Any` | — |
| `derived_facts(rule: str) -> list[dict[str, Any]] | None` | — |
| `rows() -> list[dict[str, Any]] | None` | — |
| `columns() -> list[str] | None` | — |
| `iterations: int` *(property)* | — |
| `timed_out: bool` *(property)* | — |
| `incomplete: dict[str, Any] | None` *(property)* | — |

**Attributes**

| Name | Type |
|---|---|
| `stats` | `Any` |
| `command_results` | `Any` |
| `warnings` | `Any` |
| `notices` | `list[str]` |
| `compile_warnings` | `list[dict[str, str]]` |
| `approximate_groups` | `Any` |
| `derived_fact_set` | `Any` |
| `metrics` | `QueryMetrics` |

---

## `LocyStats`

Statistics from a Locy program evaluation.

**Attributes**

| Name | Type |
|---|---|
| `strata_evaluated` | `int` |
| `total_iterations` | `int` |
| `derived_nodes` | `int` |
| `derived_edges` | `int` |
| `evaluation_time_secs` | `float` |
| `queries_executed` | `int` |
| `mutations_executed` | `int` |
| `peak_memory_bytes` | `int` |
| `hypothetical_strata_evaluated` | `int` |
| `hypothetical_strata_reused` | `int` |
| `hypothetical_facts_derived` | `int` |
| `sequenced_strata_evaluated` | `int` |
| `sequenced_strata_reused` | `int` |

---

## `Message`

A message in a conversation (role + text content).

| Signature | Description |
|---|---|
| `Message(role: str, content: str)` *(constructor)* | — |
| `user(text: str) -> Message` *(static)* | — |
| `assistant(text: str) -> Message` *(static)* | — |
| `system(text: str) -> Message` *(static)* | — |

**Attributes**

| Name | Type |
|---|---|
| `role` | `str` |
| `content` | `str` |

---

## `ModelRuntime`

An opaque handle to a Xervo model runtime.

| Signature | Description |
|---|---|
| `from_catalog_str(json: str) -> ModelRuntime` *(static)* | — |
| `from_catalog_file(path: str) -> ModelRuntime` *(static)* | — |
| `async from_catalog_str_async(json: str) -> ModelRuntime` *(static)* | — |
| `async from_catalog_file_async(path: str) -> ModelRuntime` *(static)* | — |
| `contains_alias(alias: str) -> bool` | — |

---

## `Node`

A graph node returned from a Cypher query.

| Signature | Description |
|---|---|
| `id: Vid` *(property)* | — |
| `element_id: Vid` *(property)* | — |
| `labels: list[str]` *(property)* | — |
| `properties: dict[str, Any]` *(property)* | — |
| `get(key: str, default: Any=None) -> Any` | — |
| `keys() -> list[str]` | — |
| `values() -> list[Any]` | — |
| `items() -> list[tuple[str, Any]]` | — |
| `__getitem__(key: str) -> Any` | — |

---

## `Params`

Session-scoped parameter store, returned by ``Session.params()``.

| Signature | Description |
|---|---|
| `set(key: str, value: Any) -> None` | — |
| `get(key: str) -> Any | None` | — |
| `unset(key: str) -> Any | None` | — |
| `get_all() -> dict[str, Any]` | — |
| `set_all(params: dict[str, Any]) -> None` | — |

---

## `Path`

A graph path (alternating sequence of nodes and edges).

| Signature | Description |
|---|---|
| `nodes: list[Node]` *(property)* | — |
| `edges: list[Edge]` *(property)* | — |
| `start: Node | None` *(property)* | — |
| `end: Node | None` *(property)* | — |
| `is_empty() -> bool` | — |
| `__getitem__(idx: int) -> Node | Edge` | — |

---

## `PreparedLocy`

A prepared Locy program that can be executed multiple times.

| Signature | Description |
|---|---|
| `execute(params: dict[str, Any] | None=None) -> LocyResult` | — |
| `program_text() -> str` | — |
| `bind() -> PreparedLocyBinder` | — |

---

## `PreparedLocyBinder`

A fluent binder for executing a prepared Locy program.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> PreparedLocyBinder` | — |
| `execute() -> LocyResult` | — |

---

## `PreparedQuery`

A prepared Cypher query that can be executed multiple times.

| Signature | Description |
|---|---|
| `execute(params: dict[str, Any] | None=None) -> QueryResult` | — |
| `query_text() -> str` | — |
| `bind() -> PreparedQueryBinder` | — |

---

## `PreparedQueryBinder`

A fluent binder for executing a prepared Cypher query.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> PreparedQueryBinder` | — |
| `execute() -> QueryResult` | — |

---

## `ProfileOutput`

Typed output from ``session.query_with(cypher).profile()``.

**Attributes**

| Name | Type |
|---|---|
| `total_time_ms` | `int` |
| `peak_memory_bytes` | `int` |
| `plan_text` | `str` |
| `operators` | `Any` |
| `logical_planning_ms` | `float` |
| `physical_planning_ms` | `float` |
| `physical_plans` | `int` |
| `warnings` | `list[str]` |

---

## `PromoteOptions`

Options for `Uni.promote_from_fork_with_options`.

| Signature | Description |
|---|---|
| `PromoteOptions(upsert: bool=False, delete_promotion: bool=False, on_conflict: ConflictPolicy=...)` *(constructor)* | — |

**Attributes**

| Name | Type |
|---|---|
| `upsert` | `bool` |
| `delete_promotion` | `bool` |

---

## `PromotePattern`

Selector for which rows `Uni.promote_from_fork` copies up.

| Signature | Description |
|---|---|
| `label(label: str, where_clause: str | None=None) -> PromotePattern` *(class method)* | — |
| `edge_type(edge_type: str, where_clause: str | None=None) -> PromotePattern` *(class method)* | — |

**Attributes**

| Name | Type |
|---|---|
| `kind` | `str` |

---

## `PromoteReport`

Outcome counts from `Uni.promote_from_fork`.

**Attributes**

| Name | Type |
|---|---|
| `vertices_inserted` | `int` |
| `vertices_updated` | `int` |
| `vertices_skipped_no_op` | `int` |
| `vertices_deleted` | `int` |
| `vertices_skipped_no_ext_id_for_delete` | `int` |
| `vertices_conflicting` | `int` |
| `vertices_skipped_uid_conflict` | `int` |
| `edges_inserted` | `int` |
| `edges_skipped` | `int` |
| `edges_skipped_duplicate` | `int` |
| `edges_skipped_no_endpoint` | `int` |
| `per_pattern_inserted` | `list[int]` |

---

## `PropertyChange`

A single property's before/after pair within a diff.

**Attributes**

| Name | Type |
|---|---|
| `key` | `str` |
| `before` | `Any | None` |
| `after` | `Any | None` |

---

## `PropertyInfo`

Information about a property.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `data_type` | `str` |
| `nullable` | `bool` |
| `is_indexed` | `bool` |
| `description` | `str | None` |

---

## `QueryCommandResult`

Result from a Locy QUERY command.

| Signature | Description |
|---|---|
| `command_type: str` *(property)* | — |
| `rows: list[dict[str, Any]]` *(property)* | — |
| `__getitem__(key: str) -> Any` | — |

---

## `QueryCursor`

Streaming cursor for large result sets.

| Signature | Description |
|---|---|
| `columns: list[str]` *(property)* | — |
| `fetch_one() -> Row | None` | — |
| `fetch_many(n: int) -> list[Row]` | — |
| `fetch_all() -> list[Row]` | — |
| `close() -> None` | — |
| `__enter__() -> QueryCursor` | — |
| `__exit__(exc_type: type[BaseException] | None=None, exc_val: BaseException | None=None, exc_tb: Any=None) -> bool` | — |

---

## `QueryMetrics`

Query performance metrics returned with every query result.

**Attributes**

| Name | Type |
|---|---|
| `parse_time_ms` | `float` |
| `plan_time_ms` | `float` |
| `exec_time_ms` | `float` |
| `total_time_ms` | `float` |
| `rows_returned` | `int` |
| `rows_scanned` | `int` |
| `bytes_read` | `int` |
| `plan_cache_hit` | `bool` |
| `l0_reads` | `int` |
| `storage_reads` | `int` |
| `cache_hits` | `int` |
| `branch_scans` | `int` |
| `snapshot_reads` | `int` |
| `index_scans` | `int` |
| `index_comparisons` | `int` |
| `scans_reported` | `int` |
| `vector_index_scans` | `int` |
| `fts_index_scans` | `int` |
| `searches_reported` | `int` |
| `lance_iops` | `int` |
| `subquery_executions` | `int` |
| `physical_plans` | `int` |
| `physical_plan_time_ms` | `float` |
| `shortest_path_searches` | `int` |
| `shortest_path_adjacency_reads` | `int` |
| `rewrites_declined` | `int` |
| `rewrites_declined_by_reason` | `dict[str, int]` |

---

## `QueryResult`

Rich query result with rows, metrics, warnings, and column names.

| Signature | Description |
|---|---|
| `rows: list[Row]` *(property)* | — |
| `__getitem__(idx: int) -> Row` | — |
| `__getitem__(idx: slice) -> list[Row]` | — |

**Attributes**

| Name | Type |
|---|---|
| `metrics` | `QueryMetrics` |
| `warnings` | `list[QueryWarning]` |
| `columns` | `list[str]` |

---

## `QueryType`

Query type discriminator for hook contexts.

| Signature | Description |
|---|---|
| `CYPHER() -> str` *(static)* | — |
| `LOCY() -> str` *(static)* | — |
| `EXECUTE() -> str` *(static)* | — |

---

## `QueryWarning`

A query warning emitted during execution (e.g., missing index).

**Attributes**

| Name | Type |
|---|---|
| `code` | `str` |
| `message` | `str` |

---

## `Row`

A query result row with named columns.

| Signature | Description |
|---|---|
| `columns: list[str]` *(property)* | — |
| `get(column: str, default: Any=None) -> Any` | — |
| `to_dict() -> dict[str, Any]` | — |
| `__getitem__(key: str | int) -> Any` | — |

---

## `RuleInfo`

Metadata about a registered Locy rule.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `clause_count` | `int` |
| `is_recursive` | `bool` |

---

## `RulePromotionError`

A rule promotion error from a transaction commit.

**Attributes**

| Name | Type |
|---|---|
| `rule_text` | `str` |
| `error` | `str` |

---

## `RuleRegistry`

Facade for managing pre-compiled Locy rules.

| Signature | Description |
|---|---|
| `register(program: str) -> None` | — |
| `remove(name: str) -> bool` | — |
| `list() -> list[str]` | — |
| `get(name: str) -> RuleInfo | None` | — |
| `clear() -> None` | — |
| `count() -> int` | — |

---

## `Schema`

A read-only snapshot of the database schema.

| Signature | Description |
|---|---|
| `version: int` *(property)* | — |
| `label_names: list[str]` *(property)* | — |
| `edge_type_names: list[str]` *(property)* | — |
| `label_count: int` *(property)* | — |
| `edge_type_count: int` *(property)* | — |
| `label_info(name: str) -> LabelInfo | None` | — |

---

## `SchemaBuilder`

Builder for defining database schema.

| Signature | Description |
|---|---|
| `current() -> dict[str, Any]` | — |
| `current_typed() -> Schema` | — |
| `label(name: str, *, description: str | None=None) -> LabelBuilder` | — |
| `edge_type(name: str, from_labels: list[str], to_labels: list[str], *, description: str | None=None) -> EdgeTypeBuilder` | — |
| `apply() -> None` | — |

---

## `Session`

A query session with scoped variables.

| Signature | Description |
|---|---|
| `params() -> Params` | — |
| `query(cypher: str, params: dict[str, Any] | None=None) -> QueryResult` | — |
| `query_with(cypher: str) -> SessionQueryBuilder` | — |
| `run(cypher: str) -> QueryResult` | — |
| `locy(program: str, params: dict[str, Any] | None=None) -> LocyResult` | — |
| `locy_with(program: str) -> SessionLocyBuilder` | — |
| `rules() -> RuleRegistry` | — |
| `compile_locy(program: str) -> CompiledProgram` | — |
| `prepare(cypher: str) -> PreparedQuery` | — |
| `prepare_locy(program: str) -> PreparedLocy` | — |
| `tx() -> Transaction` | — |
| `scratch() -> Transaction` | Begin a scratch transaction: like ``tx()``, but ``commit()`` is refused, so its writes are always discarded. |
| `tx_with() -> TransactionBuilder` | — |
| `fork(name: str) -> ForkBuilder` | — |
| `fork_schema() -> ForkSchemaBuilder` | — |
| `is_forked() -> bool` | — |
| `flush() -> None` | — |
| `bulk_load_applied(load_id: str) -> bool` | Whether the bulk load ``load_id``, run through this session, reached its commit point. |
| `pin_to_version(snapshot_id: str) -> None` | — |
| `pin_to_timestamp(epoch_secs: float) -> None` | — |
| `refresh() -> None` | — |
| `is_pinned() -> bool` | — |
| `add_hook(name: str, hook: Any) -> None` | — |
| `remove_hook(name: str) -> bool` | — |
| `list_hooks() -> list[str]` | — |
| `clear_hooks() -> None` | — |
| `watch() -> CommitStream` | — |
| `watch_with() -> WatchBuilder` | — |
| `cancel() -> None` | — |
| `cancellation_token() -> CancellationToken` | — |
| `id() -> str` | — |
| `capabilities() -> SessionCapabilities` | — |
| `metrics() -> SessionMetrics` | — |
| `set_plugin_id(plugin_id: str) -> None` | — |
| `set_plugin_version(version: str) -> None` | — |
| `load_python_plugin(module_src: str, module_name: str, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | — |
| `finalize_plugin(plugin_id: str, version: str | None=None, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | — |
| `scalar_fn(name: str, args: Any, returns: str, vectorized: bool=False, determinism: str='pure', null_handling: str='propagate') -> Callable[..., Any]` | Declare a scalar function of the plugin under construction. |
| `aggregate_fn(name: str, args: Any, returns: str, determinism: str='pure', null_handling: str='propagate') -> Callable[..., Any]` | Declare an aggregate of the plugin under construction. |
| `procedure(name: str, args: Any, yields: Any, mode: str='read', null_handling: str='user_handled') -> Callable[..., Any]` | Declare a procedure of the plugin under construction. |
| `__enter__() -> Session` | — |
| `__exit__(exc_type: type[BaseException] | None=None, exc_val: BaseException | None=None, exc_tb: Any=None) -> bool` | — |
| `compile_locy_with_config(program: str, config: LocyConfig | dict[str, Any]) -> CompiledProgram` | — |
| `build_fork_local_index(label: str, column: str, kind: str) -> None` | — |
| `execute_with_retry(cypher: str) -> ExecuteResult` | — |
| `replacement_scans_enabled() -> bool` | — |
| `set_replacement_scans(enabled: bool) -> None` | — |

---

## `SessionCapabilities`

Session capabilities snapshot.

**Attributes**

| Name | Type |
|---|---|
| `can_write` | `bool` |
| `can_pin` | `bool` |
| `isolation` | `str` |
| `has_notifications` | `bool` |
| `write_lease` | `str | None` |

---

## `SessionLocyBuilder`

Fluent builder for Locy evaluation on a session.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> SessionLocyBuilder` | — |
| `params(params: dict[str, Any]) -> SessionLocyBuilder` | — |
| `timeout(seconds: float) -> SessionLocyBuilder` | — |
| `max_iterations(n: int) -> SessionLocyBuilder` | — |
| `max_memory(bytes: int) -> SessionLocyBuilder` | — |
| `with_config(config: dict[str, Any] | LocyConfig) -> SessionLocyBuilder` | — |
| `cancellation_token(token: CancellationToken) -> SessionLocyBuilder` | — |
| `run() -> LocyResult` | — |
| `explain() -> LocyExplainOutput` | — |
| `profile() -> tuple[LocyResult, LocyProfileOutput]` | — |

---

## `SessionMetrics`

Metrics for a session's lifetime.

**Attributes**

| Name | Type |
|---|---|
| `session_id` | `str` |
| `active_since_secs` | `float` |
| `queries_executed` | `int` |
| `locy_evaluations` | `int` |
| `total_query_time_secs` | `float` |
| `transactions_committed` | `int` |
| `transactions_rolled_back` | `int` |
| `total_rows_returned` | `int` |
| `total_rows_scanned` | `int` |
| `plan_cache_hits` | `int` |
| `plan_cache_misses` | `int` |
| `plan_cache_size` | `int` |

---

## `SessionQueryBuilder`

Fluent builder for parameterized read queries on a session.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> SessionQueryBuilder` | — |
| `params(params: dict[str, Any]) -> SessionQueryBuilder` | — |
| `timeout(seconds: float) -> SessionQueryBuilder` | — |
| `max_memory(bytes: int) -> SessionQueryBuilder` | — |
| `cancellation_token(token: CancellationToken) -> SessionQueryBuilder` | — |
| `fetch_all() -> QueryResult` | — |
| `fetch_one() -> Row | None` | — |
| `cursor() -> QueryCursor` | — |
| `explain() -> ExplainOutput` | — |
| `profile() -> tuple[QueryResult, ProfileOutput]` | — |

---

## `SessionTemplate`

A pre-configured session factory.

| Signature | Description |
|---|---|
| `create() -> Session` | — |

---

## `SessionTemplateBuilder`

Builder for pre-configured session templates.

| Signature | Description |
|---|---|
| `param(key: str, value: Any) -> SessionTemplateBuilder` | — |
| `rules(program: str) -> SessionTemplateBuilder` | — |
| `hook(name: str, hook: Any) -> SessionTemplateBuilder` | — |
| `query_timeout(seconds: float) -> SessionTemplateBuilder` | — |
| `transaction_timeout(seconds: float) -> SessionTemplateBuilder` | — |
| `build() -> SessionTemplate` | — |

---

## `SnapshotInfo`

Information about a database snapshot.

**Attributes**

| Name | Type |
|---|---|
| `snapshot_id` | `str` |
| `name` | `str | None` |
| `created_at` | `str` |
| `version_hwm` | `int` |

---

## `SparseVector`

Learned-sparse vector (term-id -> weight) for SPLADE/BGE-M3 retrieval.

| Signature | Description |
|---|---|
| `SparseVector(indices: list[int], values: list[float])` *(constructor)* | — |
| `from_dict(mapping: dict[int, float]) -> SparseVector` *(static)* | — |
| `indices: list[int]` *(property)* | — |
| `values: list[float]` *(property)* | — |
| `to_dict() -> dict[int, float]` | — |

---

## `StreamingAppender`

Streaming data appender for a single label.

| Signature | Description |
|---|---|
| `append(properties: dict[str, Any]) -> None` | Buffer one row, staging the buffer once it is full. |
| `write_batch(batch: Any) -> None` | — |
| `finish() -> BulkStats` | — |
| `abort() -> None` | — |
| `buffered_count() -> int` | — |
| `__enter__() -> StreamingAppender` | — |
| `__exit__(exc_type: type[BaseException] | None=None, exc_val: BaseException | None=None, exc_tb: Any=None) -> bool` | — |

---

## `Time` — extends `time`

A ``datetime.time`` with nanoseconds.

| Signature | Description |
|---|---|
| `Time(hour: int=0, minute: int=0, second: int=0, microsecond: int=0, tzinfo: tzinfo | None=None, *, nanosecond: int=0, fold: int=0)` *(constructor)* | — |
| `of(value: str | time) -> Self` *(class method)* | — |
| `fromisoformat(time_string: str, /) -> Self` *(class method)* | — |
| `nanosecond: int` *(property)* | — |
| `replace(*args: Any, nanosecond: int | None=None, **changes: Any) -> Self` | — |

---

## `TokenUsage`

Token usage statistics from a generation call.

**Attributes**

| Name | Type |
|---|---|
| `prompt_tokens` | `int` |
| `completion_tokens` | `int` |
| `total_tokens` | `int` |

---

## `Transaction`

A database transaction with ACID guarantees.

| Signature | Description |
|---|---|
| `query(cypher: str, params: dict[str, Any] | None=None) -> QueryResult` | — |
| `query_with(cypher: str) -> TxQueryBuilder` | — |
| `execute(cypher: str, params: dict[str, Any] | None=None) -> ExecuteResult` | — |
| `execute_with(cypher: str) -> TxExecuteBuilder` | — |
| `locy(program: str, params: dict[str, Any] | None=None) -> LocyResult` | — |
| `locy_with(program: str) -> TxLocyBuilder` | — |
| `apply(derived: DerivedFactSet) -> ApplyResult` | — |
| `apply_with(derived: DerivedFactSet) -> ApplyBuilder` | — |
| `rules() -> RuleRegistry` | — |
| `prepare(cypher: str) -> PreparedQuery` | — |
| `prepare_locy(program: str) -> PreparedLocy` | — |
| `commit() -> CommitResult` | — |
| `rollback() -> None` | — |
| `id() -> str` | — |
| `started_at_version() -> int` | — |
| `is_dirty() -> bool` | — |
| `is_completed() -> bool` | — |
| `cancel() -> None` | — |
| `cancellation_token() -> CancellationToken` | — |
| `bulk_writer() -> TxBulkWriterBuilder` | — |
| `appender(label: str) -> StreamingAppender` | — |
| `appender_builder(label: str) -> TxAppenderBuilder` | — |
| `__enter__() -> Transaction` | — |
| `__exit__(exc_type: type[BaseException] | None=None, exc_val: BaseException | None=None, exc_tb: Any=None) -> bool` | — |

---

## `TransactionBuilder`

Builder for creating a transaction with options.

| Signature | Description |
|---|---|
| `timeout(seconds: float) -> TransactionBuilder` | — |
| `isolation(level: str) -> TransactionBuilder` | — |
| `start() -> Transaction` | — |

---

## `TxAppenderBuilder`

Builder for configuring a StreamingAppender within a transaction.

| Signature | Description |
|---|---|
| `batch_size(size: int) -> TxAppenderBuilder` | — |
| `defer_vector_indexes(defer: bool) -> TxAppenderBuilder` | ``True``: the label's vector indexes are rebuilt by the background index worker after ``finish``; unset or ``False``: before ``finish`` returns. |
| `defer_scalar_indexes(defer: bool) -> TxAppenderBuilder` | As ``defer_vector_indexes``, for every non-vector index. |
| `max_buffer_size_bytes(size: int) -> TxAppenderBuilder` | — |
| `skip_before_triggers(skip: bool) -> TxAppenderBuilder` | — |
| `build() -> StreamingAppender` | — |

---

## `TxBulkWriterBuilder`

Builder for configuring bulk data loading within a transaction.

| Signature | Description |
|---|---|
| `defer_vector_indexes(defer: bool) -> TxBulkWriterBuilder` | ``True``: the loaded labels' vector, multi-vector and sparse-vector indexes are marked stale at commit and rebuilt by the background index worker. |
| `defer_scalar_indexes(defer: bool) -> TxBulkWriterBuilder` | As ``defer_vector_indexes``, for every non-vector index (scalar, full-text, JSON full-text, inverted). |
| `batch_size(size: int) -> TxBulkWriterBuilder` | — |
| `async_indexes(async_: bool) -> TxBulkWriterBuilder` | Rebuild indexes in the background after commit: the default for each index kind whose own ``defer_*_indexes`` flag is unset. |
| `validate_constraints(validate: bool) -> TxBulkWriterBuilder` | — |
| `max_buffer_size_bytes(size: int) -> TxBulkWriterBuilder` | — |
| `on_progress(callback: Callable[[BulkProgress], None]) -> TxBulkWriterBuilder` | Call ``callback`` as the load progresses, from inside the insert or commit. |
| `skip_before_triggers(skip: bool) -> TxBulkWriterBuilder` | — |
| `build() -> BulkWriter` | — |

---

## `TxExecuteBuilder`

Fluent builder for mutations within a transaction.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> TxExecuteBuilder` | — |
| `timeout(seconds: float) -> TxExecuteBuilder` | — |
| `max_memory(bytes: int) -> TxExecuteBuilder` | — |
| `cancellation_token(token: CancellationToken) -> TxExecuteBuilder` | — |
| `run() -> ExecuteResult` | — |
| `profile() -> tuple[ExecuteResult, ProfileOutput]` | — |
| `params(params: dict[str, Any]) -> TxExecuteBuilder` | — |

---

## `TxLocyBuilder`

Fluent builder for Locy evaluation within a transaction.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> TxLocyBuilder` | — |
| `timeout(seconds: float) -> TxLocyBuilder` | — |
| `max_iterations(n: int) -> TxLocyBuilder` | — |
| `max_memory(bytes: int) -> TxLocyBuilder` | — |
| `with_config(config: dict[str, Any] | LocyConfig) -> TxLocyBuilder` | — |
| `cancellation_token(token: CancellationToken) -> TxLocyBuilder` | — |
| `run() -> LocyResult` | — |
| `profile() -> tuple[LocyResult, LocyProfileOutput]` | — |
| `params(params: dict[str, Any]) -> TxLocyBuilder` | — |

---

## `TxQueryBuilder`

Fluent builder for read queries within a transaction.

| Signature | Description |
|---|---|
| `param(name: str, value: Any) -> TxQueryBuilder` | — |
| `timeout(seconds: float) -> TxQueryBuilder` | — |
| `max_memory(bytes: int) -> TxQueryBuilder` | — |
| `cancellation_token(token: CancellationToken) -> TxQueryBuilder` | — |
| `profile() -> tuple[QueryResult, ProfileOutput]` | — |
| `fetch_all() -> QueryResult` | — |
| `fetch_one() -> Row | None` | — |
| `execute() -> ExecuteResult` | — |
| `cursor() -> QueryCursor` | — |

---

## `Uni`

The main synchronous Uni database interface.

| Signature | Description |
|---|---|
| `open(path: str) -> Uni` *(static)* | — |
| `temporary() -> Uni` *(static)* | — |
| `in_memory() -> Uni` *(static)* | — |
| `create(path: str) -> Uni` *(static)* | — |
| `open_existing(path: str) -> Uni` *(static)* | — |
| `builder() -> UniBuilder` *(static)* | — |
| `session() -> Session` | — |
| `session_template() -> SessionTemplateBuilder` | — |
| `schema() -> SchemaBuilder` | — |
| `label_exists(name: str) -> bool` | — |
| `edge_type_exists(name: str) -> bool` | — |
| `list_labels() -> list[str]` | — |
| `list_edge_types() -> list[str]` | — |
| `get_label_info(name: str) -> LabelInfo | None` | — |
| `get_edge_type_info(name: str) -> EdgeTypeInfo | None` | — |
| `load_schema(path: str) -> None` | — |
| `save_schema(path: str) -> None` | — |
| `bulk_load_applied(load_id: str) -> bool` | Whether the bulk load ``load_id`` reached its commit point. |
| `rules() -> RuleRegistry` | — |
| `xervo() -> Xervo` | — |
| `compaction() -> Compaction` | — |
| `indexes() -> Indexes` | — |
| `uri: str` *(property)* | — |
| `flush() -> None` | — |
| `create_snapshot(name: str) -> str` | — |
| `list_snapshots() -> list[SnapshotInfo]` | — |
| `restore_snapshot(snapshot_id: str) -> None` | — |
| `delete_snapshot(snapshot_id: str) -> None` | — |
| `list_forks() -> list[ForkInfo]` | — |
| `fork_info(name: str) -> ForkInfo | None` | — |
| `check_forks(name: str | None=None) -> list[ForkCheck]` | Check that forks find the files they inherited. |
| `drop_fork(name: str) -> None` | — |
| `drop_fork_cascade(name: str) -> None` | — |
| `tag_fork(fork_name: str, tag: str) -> None` | — |
| `untag_fork(fork_name: str, tag: str) -> None` | — |
| `list_fork_tags(fork_name: str) -> list[str]` | — |
| `diff_fork_primary(fork_name: str) -> ForkDiff` | — |
| `diff_forks(a: str, b: str) -> ForkDiff` | — |
| `promote_from_fork(fork_name: str, patterns: list[PromotePattern]) -> PromoteReport` | — |
| `promote_from_fork_with_options(fork_name: str, patterns: list[PromotePattern], options: PromoteOptions) -> PromoteReport` | — |
| `metrics() -> DatabaseMetrics` | — |
| `config() -> dict[str, Any]` | — |
| `write_lease() -> WriteLease | None` | — |
| `shutdown() -> None` | — |
| `load_rhai_plugin(script: str, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | — |
| `load_wasm_component(wasm_bytes: bytes, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | Not in the published wheels: build from source with `--features wasm-plugins`. |
| `load_wasm_extism(wasm_bytes: bytes, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | Not in the published wheels: build from source with `--features extism-plugins`. |
| `__enter__() -> Uni` | — |
| `__exit__(exc_type: type[BaseException] | None=None, exc_val: BaseException | None=None, exc_tb: Any=None) -> bool` | — |
| `recovery_trigger_skips() -> list[dict[str, Any]]` | Triggers that did not fire for the commits this open recovered from the WAL. |
| `background_task_count() -> int` | — |
| `load_python_plugin(module_src: str, module_name: str, grants: list[str] | None=None, limits: dict[str, Any] | None=None) -> dict[str, Any]` | — |
| `plugins() -> list[tuple[str, int, str]]` | Installed plugins in install order, as ``(plugin_id, generation, state)``. |
| `remove_plugin(plugin_id: str) -> None` | Unload the installed plugin ``plugin_id``. |

---

## `UniAuthenticationError` — extends `UniError`

The credentials matched no authentication provider, or it rejected them.

**Attributes**

| Name | Type |
|---|---|
| `reason` | `str` |

---

## `UniAuthorizationDeniedError` — extends `UniPermissionDeniedError`

An authorization policy denied the operation for the session's principal.

**Attributes**

| Name | Type |
|---|---|
| `reason` | `str` |

---

## `UniBuilder`

Builder for creating or opening a Uni database.

| Signature | Description |
|---|---|
| `open(path: str) -> UniBuilder` *(static)* | — |
| `create(path: str) -> UniBuilder` *(static)* | — |
| `open_existing(path: str) -> UniBuilder` *(static)* | — |
| `temporary() -> UniBuilder` *(static)* | — |
| `in_memory() -> UniBuilder` *(static)* | — |
| `hybrid(local_path: str, remote_url: str) -> UniBuilder` | — |
| `cache_size(bytes: int) -> UniBuilder` | — |
| `parallelism(n: int) -> UniBuilder` | — |
| `schema_file(path: str) -> UniBuilder` | — |
| `xervo_catalog_from_str(json: str) -> UniBuilder` | — |
| `xervo_catalog_from_file(path: str) -> UniBuilder` | — |
| `xervo_runtime(runtime: ModelRuntime) -> UniBuilder` | — |
| `cloud_config(config: dict[str, Any]) -> UniBuilder` | — |
| `storage_options(options: dict[str, str]) -> UniBuilder` | — |
| `config(config: dict[str, Any]) -> UniBuilder` | — |
| `batch_size(size: int) -> UniBuilder` | — |
| `wal_enabled(enabled: bool) -> UniBuilder` | — |
| `read_only() -> UniBuilder` | — |
| `set_aside_stale_wal() -> UniBuilder` | — |
| `skip_invalid_locy_rules(skip: bool) -> UniBuilder` | — |
| `write_lease(lease: WriteLease) -> UniBuilder` | — |
| `strict_schema(enabled: bool) -> UniBuilder` | — |
| `max_forks(cap: int | None) -> UniBuilder` | — |
| `fork_default_ttl(ttl: timedelta | None) -> UniBuilder` | — |
| `fork_sweeper_interval(interval: timedelta) -> UniBuilder` | — |
| `disable_fork_sweeper(disabled: bool) -> UniBuilder` | — |
| `build() -> Uni` | — |

---

## `UniBulkCommitIncompleteError` — extends `UniError`

A bulk load is committed, but its publish could not be finished by the commit.

**Attributes**

| Name | Type |
|---|---|
| `load_id` | `str` |
| `reason` | `str` |

---

## `UniBulkCommitOutcomeUnknownError` — extends `UniError`

Whether a bulk load committed is unknown.

**Attributes**

| Name | Type |
|---|---|
| `load_id` | `str` |
| `reason` | `str` |

---

## `UniBulkLoadBlockedByTriggerError` — extends `UniError`

A bulk load was refused because a synchronous before-trigger watches it.

**Attributes**

| Name | Type |
|---|---|
| `trigger` | `str` |
| `target` | `str` |

---

## `UniBulkLoadFailedError` — extends `UniError`

An insert, append or flush of a bulk load failed after it had taken rows.

**Attributes**

| Name | Type |
|---|---|
| `load_id` | `str` |
| `reason` | `str` |

---

## `UniBulkLoadUnsupportedError` — extends `UniError`

The storage backend cannot run a bulk load (it cannot stage rows).

**Attributes**

| Name | Type |
|---|---|
| `reason` | `str` |

---

## `UniCancelledError` — extends `UniError`

Operation was cancelled.

---

## `UniCommitTimeoutError` — extends `UniError`

Transaction commit timed out waiting for the writer lock.

---

## `UniConstraintConflictError` — extends `UniError`

Commit-time uniqueness race (e.g. concurrent MERGE on the same key).

---

## `UniConstraintError` — extends `UniError`

Constraint violation.

---

## `UniDatabaseLockedError` — extends `UniError`

Kept for compatibility; nothing raises it (see ``UniStoreLockedError``).

---

## `UniEdgeEndpointError` — extends `UniConstraintError`

A relationship's endpoint lacks every label its declared edge type allows.

**Attributes**

| Name | Type |
|---|---|
| `edge_type` | `str` |
| `endpoint` | `str` |
| `labels` | `list[str]` |
| `allowed` | `list[str]` |

---

## `UniEdgeIdentityError` — extends `UniConstraintError`

A ``SET`` / ``REMOVE`` on a relationship named other endpoints or another type.

**Attributes**

| Name | Type |
|---|---|
| `eid` | `int` |
| `stored` | `str` |
| `requested` | `str` |

---

## `UniEdgeTypeAlreadyExistsError` — extends `UniError`

Edge type already exists in schema.

---

## `UniEdgeTypeNotFoundError` — extends `UniError`

Edge type not found in schema.

---

## `UniEphemeralWriteError` — extends `UniQueryError`

A write targeted an ephemeral (in-query, return-only) node or edge.

**Attributes**

| Name | Type |
|---|---|
| `kind` | `str` |
| `id` | `int` |

---

## `UniError` — extends `Exception`

Base exception for all Uni database errors.

---

## `UniForkAlreadyExistsError` — extends `UniError`

`Session.fork(name).new_()` called against an existing fork.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |

---

## `UniForkBudgetExceededError` — extends `UniError`

`Session.fork(name)` refused because `max_forks` is at capacity.

**Attributes**

| Name | Type |
|---|---|
| `current` | `int` |
| `max` | `int` |

---

## `UniForkCorruptRegistryError` — extends `UniError`

Fork registry on disk is malformed.

---

## `UniForkDamagedError` — extends `UniError`

Opening or reading a fork failed because files it needs are not there.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `state` | `Literal['damaged', 'moved', 'copied']` |
| `tables` | `list[str]` |
| `missing` | `int` |

---

## `UniForkHasChildrenError` — extends `UniError`

`drop_fork` refused because nested children exist.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `children` | `list[str]` |

---

## `UniForkInUseError` — extends `UniError`

Drop refused because forked sessions are still alive.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `holder_count` | `int` |

---

## `UniForkInflightTxError` — extends `UniError`

Drop refused because a transaction has uncommitted mutations.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |

---

## `UniForkLifecycleError` — extends `UniError`

A 2PC step on a fork lifecycle operation failed.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `stage` | `str` |

---

## `UniForkNameInvalidError` — extends `UniInvalidArgumentError`

The fork name is empty, all whitespace, too long, or has control characters.

**Attributes**

| Name | Type |
|---|---|
| `reason` | `str` |

---

## `UniForkNotFoundError` — extends `UniError`

Fork with the given name does not exist.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |

---

## `UniForkSubtreeInUseError` — extends `UniError`

`drop_fork_cascade` refused because the subtree has live sessions / open tx.

**Attributes**

| Name | Type |
|---|---|
| `blockers` | `list[str]` |

---

## `UniForkTaggedError` — extends `UniError`

`drop_fork` / `drop_fork_cascade` refused because a fork has tags.

**Attributes**

| Name | Type |
|---|---|
| `name` | `str` |
| `tags` | `list[str]` |

---

## `UniForkWritesNotYetSupportedError` — extends `UniError`

A write through a fork was refused because the fork cannot take writes.

---

## `UniGraphComputeIncompleteError` — extends `UniError`

A graph algorithm stopped before completing.

**Attributes**

| Name | Type |
|---|---|
| `reason` | `str` |
| `algorithm` | `str` |
| `elapsed_ms` | `int` |
| `iterations` | `int` |
| `work_charged` | `int` |
| `work_budget` | `int` |

---

## `UniHookRejectedError` — extends `UniError`

A session hook rejected the operation.

---

## `UniIOError` — extends `UniError`

I/O error.

---

## `UniId`

Universal content-addressed identifier (SHA3-256, multibase-encoded).

| Signature | Description |
|---|---|
| `UniId(multibase: str)` *(constructor)* | — |
| `to_multibase() -> str` | — |
| `as_bytes() -> bytes` | — |

---

## `UniIndexNotFoundError` — extends `UniError`

Index not found.

---

## `UniInternalError` — extends `UniError`

Internal error.

---

## `UniInvalidArgumentError` — extends `UniError`

Invalid argument.

---

## `UniInvalidIdentifierError` — extends `UniError`

Invalid identifier name.

---

## `UniLabelAlreadyExistsError` — extends `UniError`

Label already exists in schema.

---

## `UniLabelNotFoundError` — extends `UniError`

Label not found in schema.

---

## `UniLockTimeoutError` — extends `UniError`

Timed out waiting for a FOR UPDATE row lock.

---

## `UniLocyCompileError` — extends `UniQueryError`

Locy program compilation error.

---

## `UniLocyIncompleteError` — extends `UniError`

Locy evaluation stopped early (timeout or iteration/depth limit).

**Attributes**

| Name | Type |
|---|---|
| `reason` | `str` |
| `elapsed_ms` | `int` |
| `limit_ms` | `int` |
| `max_iterations` | `int` |
| `completed_strata` | `int` |
| `total_strata` | `int` |
| `incomplete_rules` | `list[str]` |
| `skipped_rules` | `list[str]` |
| `complement_rules_affected` | `list[str]` |

---

## `UniLocyRuntimeError` — extends `UniQueryError`

Locy program runtime error.

---

## `UniMemoryLimitExceededError` — extends `UniError`

A query or Locy program was refused for exceeding a memory budget.

---

## `UniModelCalibrationNotRegisteredError` — extends `UniQueryError`

A Locy model declares ``CALIBRATION <method>`` (not ``none``) but the classifier registered under its name carries no calibrator of that method (or none is registered).

**Attributes**

| Name | Type |
|---|---|
| `model` | `str` |
| `declared` | `str` |
| `registered` | `str` |

---

## `UniNotFoundError` — extends `UniError`

Database path does not exist.

---

## `UniParameterMissingError` — extends `UniQueryError`

A query refers to a ``$parameter`` the call did not supply.

**Attributes**

| Name | Type |
|---|---|
| `names` | `list[str]` |

---

## `UniParseError` — extends `UniError`

Cypher or Locy parse error.

---

## `UniPermissionDeniedError` — extends `UniError`

Permission denied.

---

## `UniPluginAbiError` — extends `UniPluginError`

The manifest's ``abi`` range matches no ABI the host supports.

---

## `UniPluginDependencyError` — extends `UniPluginError`

A non-optional ``depends_on`` entry is not installed at a satisfying version.

---

## `UniPluginError` — extends `UniError`

A plugin install, reload or removal was refused.

**Attributes**

| Name | Type |
|---|---|
| `plugin` | `str` |
| `reason` | `str` |

---

## `UniPluginInUseError` — extends `UniPluginError`

Another installed plugin depends on this one; remove the dependents first.

---

## `UniPluginInitError` — extends `UniPluginError`

A plugin's ``init()`` failed; nothing of it was installed.

---

## `UniPluginLimitError` — extends `UniError`

A call into a guest plugin went over a limit and was stopped.

**Attributes**

| Name | Type |
|---|---|
| `plugin` | `str` |
| `limit` | `str` |

---

## `UniPropertyChangeBlockedError` — extends `UniError`

`ALTER ...

**Attributes**

| Name | Type |
|---|---|
| `entity` | `str` |
| `property` | `str` |
| `change` | `str` |
| `blockers` | `list[str]` |

---

## `UniPropertyNotFoundError` — extends `UniError`

Property not found on entity.

---

## `UniQueryError` — extends `UniError`

Query execution error.

---

## `UniReadOnlyError` — extends `UniError`

Operation not supported on read-only database.

---

## `UniRegexBacktrackLimitError` — extends `UniError`

A `=~` match needed more backtracking steps than allowed.

**Attributes**

| Name | Type |
|---|---|
| `pattern` | `str` |
| `limit` | `int` |

---

## `UniRestoreBlockedByForksError` — extends `UniError`

`restore_snapshot` refused because the database has forks.

**Attributes**

| Name | Type |
|---|---|
| `forks` | `list[str]` |

---

## `UniRestoreBlockedError` — extends `UniError`

`restore_snapshot` refused because of what runs beside it.

**Attributes**

| Name | Type |
|---|---|
| `reason` | `str` |

---

## `UniRuleConflictError` — extends `UniError`

Locy rule conflict during promotion.

---

## `UniSchemaError` — extends `UniError`

Schema definition or migration error.

---

## `UniSnapshotNotFoundError` — extends `UniError`

Snapshot not found (restore_snapshot, delete_snapshot).

**Attributes**

| Name | Type |
|---|---|
| `snapshot_id` | `str` |

---

## `UniStaleDerivedFactsError` — extends `UniError`

Derived facts are stale relative to the current database version.

---

## `UniStaleWalError` — extends `UniError`

The hybrid WAL is an earlier writer's; ``set_aside_stale_wal()`` moves it.

**Attributes**

| Name | Type |
|---|---|
| `store` | `str` |
| `wal` | `str` |
| `segments` | `int` |

---

## `UniStorageError` — extends `UniError`

Storage layer error.

---

## `UniStoreLockedError` — extends `UniError`

Another handle holds the store open for writing; ``holder`` names it.

**Attributes**

| Name | Type |
|---|---|
| `store` | `str` |
| `holder` | `str` |

---

## `UniStoreRestoredError` — extends `UniError`

A snapshot was restored, or a property renamed or dropped, since the work began.

---

## `UniTimeoutError` — extends `UniError`

Operation timed out -- a Cypher query or Locy program included.

---

## `UniTransactionAlreadyCompletedError` — extends `UniError`

Transaction has already been committed or rolled back.

---

## `UniTransactionConflictError` — extends `UniError`

Transaction serialization conflict.

---

## `UniTransactionError` — extends `UniError`

Transaction error.

---

## `UniTransactionExpiredError` — extends `UniError`

Transaction exceeded its deadline.

---

## `UniTransactionRollbackOnlyError` — extends `UniTransactionError`

A previous statement in this transaction failed; it can only be rolled back.

---

## `UniTriggerRejectedError` — extends `UniError`

A synchronous before-mutation or before-commit trigger rejected the commit.

**Attributes**

| Name | Type |
|---|---|
| `trigger` | `str` |
| `reason` | `str` |

---

## `UniTypeError` — extends `UniError`

Type mismatch error.

---

## `UniUncommittedWritesError` — extends `UniTransactionError`

The operation cannot run in a transaction holding uncommitted writes.

**Attributes**

| Name | Type |
|---|---|
| `operation` | `str` |
| `reason` | `str` |

---

## `UniWriteContextAlreadyActiveError` — extends `UniError`

A write context is already active on the session.

---

## `UniWriteStalledError` — extends `UniError`

Writes are stopped at the write throttle's hard limit with compaction disabled.

**Attributes**

| Name | Type |
|---|---|
| `l1_runs` | `int` |
| `hard_limit` | `int` |

---

## `UniWriterFencedError` — extends `UniError`

This handle may no longer write (lease lost, closed, read-only).

**Attributes**

| Name | Type |
|---|---|
| `reason` | `str` |

---

## `Value`

A tagged Uni value — opt-in wrapper for explicit type discrimination.

| Signature | Description |
|---|---|
| `null() -> Value` *(static)* | — |
| `bool(v: bool) -> Value` *(static)* | — |
| `int(v: int) -> Value` *(static)* | — |
| `float(v: float) -> Value` *(static)* | — |
| `string(v: str) -> Value` *(static)* | — |
| `bytes(v: bytes) -> Value` *(static)* | — |
| `vector(v: builtins.list[builtins.float]) -> Value` *(static)* | — |
| `binary_vector(v: builtins.bytes) -> Value` *(static)* | — |
| `btic(literal: str) -> Value` *(static)* | — |
| `type_name: str` *(property)* | — |
| `is_null() -> builtins.bool` | — |
| `is_bool() -> builtins.bool` | — |
| `is_int() -> builtins.bool` | — |
| `is_float() -> builtins.bool` | — |
| `is_string() -> builtins.bool` | — |
| `is_btic() -> builtins.bool` | — |
| `to_python() -> Any` | — |

---

## `VertexDiff`

The vertex side of a `ForkDiff`.

| Signature | Description |
|---|---|
| `is_empty() -> bool` | — |
| `total_rows() -> int` | — |

**Attributes**

| Name | Type |
|---|---|
| `added` | `list[DiffVertex]` |
| `deleted` | `list[DiffVertex]` |
| `changed` | `list[VertexPropertyChange]` |

---

## `VertexPropertyChange`

A vertex's property changes.

**Attributes**

| Name | Type |
|---|---|
| `label` | `str` |
| `uid` | `str` |
| `after_uid` | `str` |
| `ext_id` | `str | None` |
| `vid` | `int | None` |
| `changes` | `list[PropertyChange]` |

---

## `Vid`

Vertex identifier (64-bit sequential ID).

| Signature | Description |
|---|---|
| `Vid(id: int)` *(constructor)* | — |
| `as_int() -> int` | — |

---

## `WatchBuilder`

Builder for configuring a commit watch stream.

| Signature | Description |
|---|---|
| `labels(labels: list[str]) -> WatchBuilder` | — |
| `edge_types(types: list[str]) -> WatchBuilder` | — |
| `debounce(seconds: float) -> WatchBuilder` | — |
| `exclude_session(session_id: str) -> WatchBuilder` | — |
| `build() -> CommitStream` | — |
| `build_async() -> AsyncCommitStream` | — |

---

## `WideDate`

A date whose year no ``datetime.date`` has: before 1 or after 9999.

| Signature | Description |
|---|---|
| `WideDate(year: int, month: int, day: int)` *(constructor)* | — |
| `of(value: str | date | WideDate) -> Self` *(class method)* | — |
| `fromisoformat(date_string: str, /) -> Self` *(class method)* | — |
| `fromordinal(ordinal: int, /) -> Self` *(class method)* | — |
| `year: int` *(property)* | — |
| `month: int` *(property)* | — |
| `day: int` *(property)* | — |
| `toordinal() -> int` | — |
| `isoformat() -> str` | — |

---

## `WriteLease`

Write lease configuration for multi-agent coordination.

| Signature | Description |
|---|---|
| `LOCAL() -> WriteLease` *(static)* | — |
| `UNENFORCED() -> WriteLease` *(static)* | — |
| `DYNAMODB(table: str) -> WriteLease` *(static)* | — |

---

## `Xervo`

Synchronous facade for embedding and text generation.

| Signature | Description |
|---|---|
| `is_available() -> bool` | — |
| `raw_runtime() -> ModelRuntime | None` | — |
| `prefetch(aliases: list[str]) -> None` | — |
| `prefetch_all() -> None` | — |
| `embed(alias: str, texts: list[str]) -> list[list[float]]` | — |
| `generate(alias: str, messages: list[Message | dict[str, Any]], max_tokens: int | None=None, temperature: float | None=None, top_p: float | None=None) -> GenerationResult` | — |
| `generate_text(alias: str, prompt: str, max_tokens: int | None=None, temperature: float | None=None, top_p: float | None=None) -> GenerationResult` | — |
| `extract_facts(input: str | list[str] | list[dict[str, str]], *, alias: str | None=None, relations: list[str | dict[str, str | None]] | None=None, entity_types: list[str | dict[str, str | None]] | None=None, schema: str | dict[str, list[str]] | None=None, top_per_pair: int | None=None, rel_offsets: dict[str, float] | None=None) -> list[ExtractedFact]` | Extract facts with a kniv v7 model (the rows of ``uni.nlp.extract``). |
| `extract_entities(input: str | list[str] | list[dict[str, str]], *, alias: str | None=None, entity_types: list[str | dict[str, str | None]] | None=None, schema: str | dict[str, list[str]] | None=None) -> list[ExtractedEntity]` | Extract typed entities with a kniv v7 model (the rows of ``uni.nlp.entities``). |
| `analyze_words(input: str | list[str] | list[dict[str, str]], *, alias: str | None=None) -> list[AnalyzedWord]` | Analyse text word by word with a kniv v7 model (the rows of ``uni.nlp.words``). |
| `analyze_sentences(input: str | list[str] | list[dict[str, str]], *, alias: str | None=None) -> list[AnalyzedSentence]` | Analyse text sentence by sentence with a kniv v7 model (the rows of ``uni.nlp.sentences``). |

---

## `ZoneOffset` — extends `tzinfo`

The offset of a named zone, where this Python has no rules for it.

| Signature | Description |
|---|---|
| `ZoneOffset(key: str, offset: timedelta)` *(constructor)* | — |
| `key: str` *(property)* | — |
| `utcoffset(dt: datetime | None, /) -> timedelta` | — |
| `dst(dt: datetime | None, /) -> None` | — |
| `tzname(dt: datetime | None, /) -> str` | — |

---

