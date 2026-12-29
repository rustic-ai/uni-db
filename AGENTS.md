# Repository Guidelines

## Project Structure & Module Organization
- `crates/`: the Rust workspace (29 crates). Load-bearing ones:
  - `uni`: public API facade (`Uni` / `Session` / `Transaction`, forks, plugins host wiring) — also hosts the bulk of the integration tests under `crates/uni/tests/`.
  - `uni-store`: storage engine — Lance (L1) backend, L0 buffers, WAL, OCC/SSI commit machinery, snapshots, compaction.
  - `uni-query`: Cypher planner + DataFusion-based executor, plus the Locy fixpoint runtime (`df_graph/locy_*`).
  - `uni-cypher`: pest grammar, parser, AST (shared by Cypher and Locy front-ends).
  - `uni-locy`: Locy compiler front-end (typecheck, stratification, probabilistic semantics).
  - `uni-plugin*`: plugin framework — `uni-plugin` (kernel/traits), `-host`, `-builtin`, and the WASM/Extism/Rhai/PyO3 loaders.
  - `uni-algo`, `uni-crdt`, `uni-fork`, `uni-bulk`, `uni-cli`: graph algorithms, CRDT types, fork engine, bulk ingest, CLI.
  - `uni-tck` / `uni-locy-tck`: openCypher and Locy conformance suites (cucumber).
- `bindings/`: PyO3 Python wheels (`uni-db` + 5 feature variants sharing one source tree) and `uni-pydantic` (OGM).
- `website/docs/`: user-facing documentation (mkdocs).
- `docs/UNI_BLACK_BOOK.md`: the internals reference (architecture source of truth).
- `examples/`, `demos/`: runnable examples, plugin samples, demo walkthroughs.

## Build, Test, and Development Commands
- `cargo build`: compile the workspace.
- `cargo run -p uni-cli`: run the CLI binary.
- `cargo nextest run`: run all tests (parallel, preferred).
- `cargo nextest run -E 'test(<name>)'`: run a specific test by name.
- `cargo nextest run --run-ignored all`: include ignored/slow perf tests.
- `cargo bench`: run Criterion benchmarks.
- `cargo fmt`: format code.
- `cargo clippy`: lint for common issues.
- Use `cargo nextest` instead of `cargo test` for regular test runs. The one
  exception is the miri lane, which uses `cargo miri test` — see the `miri` job
  in `.github/workflows/ci.yml` for why.

## Coding Style & Naming Conventions
- Follow standard Rust style and format with `rustfmt`.
- `snake_case` for modules/functions, `CamelCase` for types/traits, `SCREAMING_SNAKE_CASE` for constants.
- Keep file names aligned with module paths (e.g., `crates/uni-store/src/runtime/wal.rs`).
- Add brief comments only when logic is not obvious.

## Testing Guidelines
- Unit tests live next to code in `crates/*/src/**` with `#[cfg(test)] mod tests`.
- Integration tests live in `crates/*/tests/` (mostly `crates/uni/tests/common/`) and often use `#[tokio::test]`.
- **Consolidate integration-test binaries — hard cap of 3 per crate.** Cargo builds
  one binary per `.rs` file directly under `tests/`, each statically linking the full
  dep set (datafusion/lance/candle), so loose files explode build/link time. When
  adding a repro or integration test, add a `mod <name>;` to the crate's existing
  `tests/integration.rs` — do **not** create a new top-level `tests/<name>.rs`. A 2nd/3rd
  binary is allowed only for a documented reason (mutually-exclusive feature set, a
  loom/model-check target, or a registry test needing process isolation). Full rationale,
  mechanism, and migration recipe: `docs/test_layout.md`.
- Benchmarks go in `crates/uni/benches/` using Criterion.
- If a test is flaky or sensitive to parallelism, document the constraint in a comment at the test site.
- **An `#[ignore]`d test still has to run somewhere.** The nightly `ignored-sweep` job
  runs every ignored test except those a dedicated lane already selects and those
  listed in `ON_DEMAND` in `scripts/ci/ignored_tests.py` (each with the reason it
  cannot run unattended). Slow, model-backed and assertion-free probes belong in the
  sweep, not in `ON_DEMAND`: running them is what catches a hang or a rotted API.
- **A test behind `feature = "failpoints"` runs only if its path matches the filter of ci.yml's `failpoints` job**: end its or its module's name in `_resilience` (`check_source_patterns.py`, rule `gated-test`).
- For TCK compliance runs, use `scripts/run_tck_with_report.sh`.
- For filtered TCK subsets, use `scripts/run_tck_with_report.sh "~Match1"` (replace filter as needed).
- TCK run artifacts are written under `target/cucumber/` (results/report) and synced into `compliance_reports/` by mode.

## Commit & Pull Request Guidelines
- Use Conventional Commits as in history: `feat: ...`, `fix: ...`, `docs: ...`, `chore: ...`.
- PRs should include a short rationale, tests run, and links to related issues.
- Update `docs/UNI_BLACK_BOOK.md` when architecture or internals change, and `website/docs/` when user-facing behavior changes.

## Agent Git Safety Rule
- Do not perform any git action unless the user has explicitly instructed it in the current conversation turn.
- This includes all git commands and git-related workflows (for example: `status`, `diff`, `add`, `commit`, `push`, `pull`, `checkout`, `reset`, `merge`, `rebase`, `tag`, `stash`, `cherry-pick`).
- **Never `git commit` without the user's explicit approval in the current turn.**
  Staging, writing files, and reporting what *would* be committed are fine;
  creating the commit is not. The same applies to `push`.

## Agent GitHub Safety Rule
- **Do not create GitHub issues** unless it is genuinely a bug you have
  identified *and* have a working reproduction for. No speculative filings, no
  "class" or "proposal" issues, no filing a batch because a review or audit
  produced a list. Report findings in the conversation, or in
  `docs/proposals/`, instead.
- **Do not comment on existing issues or PRs, and do not post progress to
  GitHub.** Status belongs in the conversation and in this repo's own
  documents. `gh issue comment` / `gh pr comment` are off-limits.
- **Do not close issues by hand** (`gh issue close`). An issue closes only
  through a `Fixes #N` / `Closes #N` keyword in the body of the commit that
  resolves it, so the close follows the merge.
- Read-only `gh` usage (`issue list`, `issue view`, `pr view`) is fine.
- Rationale: an issue or comment is an outward-facing, hard-to-retract claim
  other people schedule work around. A filing without a repro asserts a defect
  that has not been shown to exist; a progress comment asserts a state the
  merged code has not reached, since local commits sit unpushed.

## Planner and executor construction — invariant
- **Never construct a planner or executor from scratch; use `env.planner()` /
  `planner.child()` and `executor.child()`.** A statement's planners all descend
  from the one `PlannerEnv` the API builds (`UniInner::planner_env`); a planner
  built mid-execution takes the executor's (`Executor::subquery_planner`,
  `GraphExecutionContext::subquery_planner`). The API's executors come from
  `UniInner::statement_executor`, and a query run on a statement's behalf is
  `Executor::child()`. `QueryPlanner::new` is private; `PlannerEnv::detached` and
  `Executor::root` are for tests and the allowlisted factory sites only
  (`scripts/ci/check_source_patterns.py`, rule `fresh-construction`). Building
  from scratch dropped the plugin registry, parameters, statistics, the L0
  manager or the config at ~19 sites (#362-#365 class K3).
- **A nested plan gets its statement's state from one handover**, never field by
  field: `GraphExecutionContext::nested`, `HybridPhysicalPlanner::nested` or
  `Executor::child`. A new piece of statement state is added there.

## Running a statement — invariants
- **A Cypher statement runs only through `crates/uni/src/api/statement.rs`.**
  Describe it as a `StatementRun` and call a terminal (`run_text`, `run_ast`,
  `run_plan`, `profile_text`, `cursor_text`, `explain_text`). They own the
  parse, the read-only and parameter checks, time travel, the plan cache, the
  limits, the deadline (from the start of the statement, planning included),
  the clock, warnings and metrics. A new option is a field of `StatementRun`.
  `check_source_patterns.py` (rule `statement-runner`) keeps
  `.statement_executor(` to the runner, a Locy program's strata and background
  work.
- **What runs in a transaction reads and writes through its `TxView`** (buffer,
  reserved ids, snapshot), taken after the row locks, which can re-pin the
  snapshot. Never pass the buffer alone.
- **A caller's statement is observed once**: gate, policies, before hooks, row
  locks, run, after hooks, in this order. An entry point calls
  `StatementObserver::start` after the policies and ends the `Observation` with
  `finish`, `fail` or `watch` (a cursor); a dropped one reports the statement
  as cancelled. A Locy program uses `ProgramObservation`. What a statement runs
  in turn (a procedure's or a trigger's body, a command of a program) is part
  of it and never observed. `hooks::hooks_once_per_statement` lists every route;
  add a new one there.

## Inputs are consumed or refused — invariant
- **Every input is honoured completely or refused with a typed error; never
  accepted and ignored.** Read an option map (procedure options, DDL `OPTIONS`,
  `WITH {..}`, a Python dict converted to `Value`) through
  `uni_common::options::OptionMap`: `take` / `take_in` / `take_enum` / `require`
  each key, then `finish()`, which refuses every key not taken. Never
  `map.get("k")` with a fallback. Its `OptionError` (prefix
  `INVALID_OPTION_TAG`) becomes `UniError::InvalidArgument`
  (`UniInvalidArgumentError` in Python).
- **A single-consumer input is destructured with every field named** (no `..`,
  no `field: _` without a registered reason), so a new field fails to compile
  until it is consumed.
- `check_source_patterns.py` (rule `consumed-inputs`) enforces both at the sites
  listed in `scripts/ci/consumed_inputs.txt`, and checks that every field of the
  wide config structs listed there is read somewhere; a dead field is listed
  `dead` with the issue that removes or wires it. Register a new option
  parser or single-consumer site there when you add one.

## Names — invariants
- **Look a label or relationship type up by its exact name only**:
  `Schema::resolve_label`, `resolve_edge_type`, `label_id_by_name`,
  `edge_type_id_by_name`. Case matters; another case is a hint, never a match.
- **A name that leaves the engine goes through `names::as_written`** (columns,
  errors, EXPLAIN, policies). Inside a plan a variable has no `.`; the parser
  encodes it with `names::in_plan`.
- **Make the path of a table or index only with `table_names::StoredNames`**
  (through `LanceDirectory` or `ReadCut::stored_names`), and read it back with
  its `table_of` / `label_of`. A path built from a name puts `Paper` and `paper`
  in one directory where the file system ignores case.
- **Any other file that belongs to a user's name is called
  `table_names::record_file(name)`** and holds the name itself. A path that a store
  listed is taken with `Path::parse`; `Path::from` percent-encodes it and finds
  nothing of a label `Café`. `check_source_patterns.py` (rule `file-name`) lists
  every function that builds a path from more than constants, with what makes it safe.
- **Create a tag or branch only through a dataset from `open_for_refs`**
  (`lance_directory`). Through any other, Lance writes the ref into a
  percent-encoded copy of the table's path first: beside the table, under a name
  that may be too long. A ref has `fork::MAX_REF` bytes at most.
- **Never make a table's name from another's** (`{table}_copy`): it is the name
  of another label's table. The table of label `X_staging` was dropped as an old
  copy of that of `X`. Rule `file-name` checks it. An index name that starts with
  `__lance` is the storage engine's (`Schema::index_name_clash` refuses it).
- **A file or ref never needs the whole name.** Long ones are cut behind a hash
  (`table_names::cut`), so `table_of` knows only names asked for before: call
  `StorageManager::learn_file_names` with the names you compare a listing with.

## Failed lookups — invariant
- **A failed lookup is an error, never absence.** Propagate it with its type; only
  a not-found error (`store_utils::is_not_found`, `is_dataset_not_found`) means
  "nothing there". Background work that must go on records the failure and keeps
  its previous state. `check_source_patterns.py` (rules `swallowed-lookup`,
  `silent-default`) enforces it; an exception needs an allowlist entry with a reason.

## Stored files — invariant
- **What an open reads is data, and may be damaged.** Parse a file the store keeps
  beside its tables with `store_utils::parse_stored` (`uni_common::core::stored`),
  whose error names the file; damage (`DamagedFile`) and a failed read are not the
  same. Nothing on the open path panics (`check_source_patterns.py`, rule
  `open-path-panic`), falls back to an older state without a word, or takes an empty
  file for an absent one. `storage::damaged_small_files` damages every file it finds
  in a store: a new kind of file is covered, and has to pass.
- **A manifest is synced before `latest` names it** (`SnapshotManager::sync_manifest`).
- **What records that a repair of stored rows is done is a `StoreMark`**, never an
  ordinary writer feature: every save stamps those, also one before the repair ran,
  and `register_missing_uids` was skipped for good that way. Only the finished repair
  publishes its mark (`StorageManager::publish_repaired`). Repairs at open live in
  `uni-store/src/storage/repairs.rs`; one may run twice, writes nothing on a read-only
  handle, and does not run where the damage cannot be.

## Plugin calls — invariant
- **`uni_plugin::call` alone decides** how many arguments a call takes, what an
  omitted one is and what a null does; `uni_plugin::convert` decides what a value
  converts to. A new call path uses both, and never checks a count or skips a null
  itself. A declared field nothing reads is wired or removed, never discarded with
  `let _ = &value.field;` (`check_source_patterns.py`, rule `discarded-field`).
- **A qualified name given as text is matched as a whole** (`QName::same_name`) **or
  through `QName::candidate_splits`**, never split at its last dot and compared by
  parts: `uni.system.ttl_sweep` is registered as `uni` + `system.ttl_sweep`. A name
  that nothing provides is refused where it is given. `check_source_patterns.py`
  (rule `name-split`) lists the sites that take a name apart.

## Waits and intervals a caller chooses — invariant
- **Never add a caller's duration to the present instant, or start a timer with it,
  as it is.** `Instant + Duration` panics where the clock ends, a timer on zero too;
  in a background task nobody sees it. Take `uni_common::deadline::bounded_wait` or
  `deadline_after`; refuse an impossible interval in `UniConfig::unsupported_option`,
  and give a new interval a line in `accepted_inputs::config_durations`.
  `check_source_patterns.py` (rule `user-wait`) lists the timers.

## Answers that a bound cuts — invariant
- **A bound that cuts an answer tells the statement, or is an error; the log alone is
  not enough.** An algorithm calls `uni_algo::algo::notices::notice`, an operator
  `GraphExecutionContext::push_warning`, a Locy command `LocyExecutionContext::notice`;
  the text names the option to raise. Look for one row more than the bound, so that an
  answer of exactly that many does not warn. `check_source_patterns.py` (rule
  `answer-bound`) wants a line in `scripts/ci/answer_bounds.txt` for each constant.
- **An `AlgoProcedure` is run with `execute_with_notices`**, and the notices are read
  when its stream has ended.

## PROFILE metrics — invariant
- **Every custom `ExecutionPlan` is metered, and unmeasured is `None`.** `execute`
  builds a `uni_plugin::metered::OperatorMeter`, passes every child stream through
  `meter.input(..)` (a child executed inside an async block too), returns
  `meter.output(..)` and `fn metrics()` returns its set; the operator itself starts
  no timer and records no rows. `OperatorStats::{actual_rows, time_ms}` are
  `Option`, `time_ms` is own compute time, and `collect_plan_metrics_inner` never
  turns a missing metric into 0; a DataFusion figure known to be wrong (full
  `SortExec`, #364; hash/cross/nested-loop join build time) is `None` too. `check_source_patterns.py` (metered-operator)
  and the plan-shape honesty gate enforce it.

## Fetch pushdown — invariant
- **Limits push a fetch into a sort only within `SortFetchBound`.** A `TopK`
  cannot spill: under a bounded pool `skip + fetch` must be at most the
  session's `batch_size` (`df_graph::fetch_pushdown`), or the full spilling
  sort stays.

## Predicate placement — invariant
- **Find the node that binds a variable only through `binding_site`** (or
  `bound_by`, which moves nothing) in `planner/pushdown.rs`, and move a predicate
  only through `QueryPlanner::place`. A conjunct leaves the `WHERE` only when
  `place` returned `true`. Never look a scan up by name: a name can be bound
  twice in a plan, and a `Project` ends every name it does not pass on. What a
  plan exposes by name (`collect_plan_variables`, `collect_variable_kinds`, the
  label and `UNWIND` value lookups) follows the same rule.
- **A `WHERE` never reaches an optional node of another clause.** An optional scan
  or step answers a filter nothing passes with a NULL row; only its own clause's
  `WHERE` means that (`Reader`).
- **An `OPTIONAL MATCH` decides per entering row.** Plan a step's input with
  `plan_optional_input`, which tags the rows below the nodes the clause scans for
  itself. `metamorphic::placement` is the oracle for all three.

## Names a plugin serves — invariant
- **A write or declaration that takes a label or edge type asks `refuse_claimed`**
  (`uni_common::core::name_claims`): the planner through `QueryPlanner::refuse_claimed`,
  everything else through `SchemaManager::refuse_claimed`. Ask for all names of an
  operation at once, before its first row; a provider may be remote. Never decide by
  `virtual_label_by_name` alone: it knows only names a query has read.
- **A plan is reused only under the same `PlanVersion`** (schema version, and the
  revisions of the database's and the session's plugin registry), a prepared Locy
  program's compiled form too.

## Identity columns — invariant
- **The end of a column's name does not make it an identity.** `n.a._vid` is the
  property `a._vid` of `n`. Ask `df_graph::common::identified_by`,
  `is_identity_column` or `owner_of_engine_column`, which take the field: a variable
  without a dot, or the type the engine gives the column. Never `ends_with("._vid")`.
  `bugs::properties_named_like_identities` runs such names over every route.

## Interned values — invariants
- **A handle (`TAG_HANDLE`) lives inside one plan's execution and nowhere else.**
  A sub-plan is a plan of its own: `execute_subplan_planned_with` and the
  statement's exits in `executor/read.rs` call `materialize_handles_in_batches`
  before the scope that owns the values ends. A new way to run a sub-plan must
  do the same.
- **It never reaches storage, the WAL, a plugin or a result.** Plugin arguments
  go through `uni_plugin::convert`, which materializes them; writes go through
  `Writer::put_in_declared_form`, which refuses one.
- **An unresolved handle is an error at every decoder.** Use
  `cypher_value_codec::decode` (a column of raw bytes is marked as one, see "Values
  and Arrow cells"); never `decode(..).unwrap_or(Bytes / Null)`.
- **Equal values have one key, not one encoding.** Never group, deduplicate, join
  or look up by a `LargeBinary` value's bytes: use `_cypher_value_key` /
  `canonical_cypher_value_key`, or decode and use `semantics::equivalence_key`. A handle differs from the equal inline
  value and from the handle of an equal list, and `1` encodes unlike `1.0`.

## Values and Arrow cells — invariants
- **Convert only with `uni_common::arrow_value`**: `cell_to_value` reads a cell,
  `encode_column` builds a column, and a plugin's side goes through
  `uni_plugin::convert`. A value crosses a boundary as a typed column or as
  CypherValue codec bytes, never as JSON in `LargeBinary`.
- **The column's `CellType` or the codec's tag decides what a cell is.** Map keys
  and text never do: a path is recognised by its exact struct layout only.
- **A map is an element only as the engine itself writes one**, `_vid` with
  `_labels` or `_eid` with a type or an endpoint: ask `Value::entity_ref`, and add
  no other spelling (`_id`, `eid`, `src`, text ids). Hide reserved names only from an
  element's keys. `arch_entity_identity` counts the sites that read these fields.
- **What a target cannot hold is a typed error**, never null, text or a default.
- **A null is an Arrow null**, never an encoded null cell. Stores up to 6.0.0
  hold such cells; `columnar_scan` reads them as null.
- A site that must convert itself needs a line in
  `scripts/ci/value_decode_sites.txt` (rule `value-decode`) with its exact count.

## Dates, times and durations — invariants
- **Read, write and move them only with `uni_common::datetime`**: `TemporalParts`,
  `parse_datetime_utc` and `parse_duration` read text; `plus_duration`,
  `CypherDuration` and `add_days` / `add_months` / `add_seconds` do the arithmetic.
  A result out of range is a `TemporalRangeError`, never wrapped, clamped or a
  panic. `check_source_patterns.py` (rule `temporal-arith`) enforces it.
- **Text is never taken for a date or a duration** by a comparison, an order, a key
  or an operator, whatever it looks like. The one exception is text that carries a
  datetime no value can hold: ask `carried_instant`.
- **The Python type of a value never depends on the value beyond a subclass**: its
  own type where that is exact, else `uni_db.Duration` / `Time` / `DateTime`, which
  extend it (`uni_db/_temporal.py`). They follow Python's rules: equal objects have
  equal hashes. Convert only with `uni_plugin_pyo3::temporal`, plugins included.

## Value semantics — invariants
- **Compare, key and order values only with `uni_common::semantics`**: `equals`
  for `=`, `equality_key` for UNIQUE and joins, `equivalence_key` for `DISTINCT`
  and grouping, `compare` for `<`, `order_key` for `ORDER BY` and `min`/`max`,
  `truth` for a condition, `key_domain` for a column that is its own key. `Value ==`
  is structural (`1` is not `1.0`) and never answers a query.
- **Locy keys rows only with `df_graph::locy_keys::KeyColumns`**: `settled()` in a
  fixpoint, exact elsewhere, and `push`'s `false` (null, NaN) matches nothing in a
  join or `IS NOT`. Which spelling a merged fact shows must never depend on row or
  partition order: take the least (`KeyColumns::spelling`).
- **A copy needs a line in `scripts/ci/value_key_sites.txt`** (rule `value-key`)
  with its exact count. Removing one of the listed copies removes its line.
- **Tables of answers hold the engines to openCypher**
  (`crates/uni/tests/common/value_semantics/`). Expected answers cite the
  openCypher 9 reference or a TCK scenario, never an engine.
  `known_failures.txt` lists the cells that are wrong today; a fix removes its
  lines, and a new line needs a reason in review.

## Functions and row expressions — invariants
- **A built-in function is one entry of `uni_query_functions::functions`.** Ask the
  table (`find`, `is_function`, `is_aggregate`, `result_type`, `check_arity`); never
  list names elsewhere (rule `function-dispatch`). `uni_plugin::call` words the
  refusal of a wrong number of arguments for built-ins and plugins alike.
- **What varies between two calls says `functions::is_repeatable`.** A plan that is
  kept holds no value of such a function: a `LIMIT` over `rand()` stays a
  `CountExpr::Param`, drawn by each execution.
- **Evaluate an expression for a row with `row_eval::eval` over a `RowEnv`.** Only
  the executor walks by itself, and answers each node with `row_eval::node`.
- **A null or a wrong type means the same in a column as in a row.** A UDF of a
  Cypher function calls the row function; it has no match on types of its own. A
  list expression takes its list through `df_graph::common::loop_lists`, all others
  through `row_eval::node::elements`; `node::is_absent` says what is a null entity.
  An omitted argument is `None`, never a null. A new function needs a line in the
  matrix of `value_semantics::arguments`.
- **A condition is `true`, `false`, null or a type error** (`semantics::truth`,
  `as_condition`); never `as_bool().unwrap_or(false)` (rule `silent-truth`).
- **Read the time with `statement_limits::statement_time`**, not `Utc::now()`.

## Required columns and per-row values — invariants
- **A column nothing reads is dropped where rows are multiplied**
  (`planner/required.rs`, `LogicalPlan::DropColumns`). A new `LogicalPlan` variant
  lists in `reads_of_node` every name its operator reads, including names it looks
  up by convention rather than by expression; a missed one is dropped below it.
  When unsure, set `everything`. An operator that copies input columns into several
  output rows belongs among the fan-out arms of `narrow`, with a case in
  `memory::fan_out`. `metamorphic::placement` and `bugs::unread_columns` compare
  the pass on and off.
- **An operator that repeats a column per output row closes its batch at
  `common::CHUNK_BYTES`** (`GraphUnwindExec`, `GraphApplyExec`): what is read above
  it is still copied, so the batch must stay bounded.
- **An expression evaluated against an expanded batch copies only the outer columns
  its body reads** (`common::repeat_outer_columns`); an expression that reads the
  batch by name (a subquery, a pattern predicate, `similar_to`) names those columns in
  `children()` with `common::columns_read_by_name`, a subquery all of them. DataFusion's
  `CASE` drops every other column, and a subquery without its outer `a` matches any node.
- **Do not copy a value to look at it.** The row evaluator (`executor/evaluate.rs`)
  answers with `Cow<Value>`; add a new access form beside `Property` and
  `ArrayIndex` with `part`, and a case in `memory::per_row_copies`. Statement
  parameters are `uni_common::Params`, never a `HashMap<String, Value>` field.
- **Nothing a `PluginRegistry` holds may hold the registry strongly.** A procedure
  that needs it keeps a `Weak` (`uni_plugin_custom`'s `HomeRegistry`); the cycle
  kept every closed database in memory. `memory::open_shutdown` checks.

## Declared and built indexes — invariants
- **What was declared about an index (metric, model, IDF) is read with
  `declared_*`; status decides only whether an artifact is used.**
  `Schema::declared_vector_index` / `declared_sparse_index` answer in every
  status; `online_vector_index` is only for choosing a physical index. A metric
  taken from an `Online` lookup ranked by L2 while a cosine index was rebuilt.
- **One failing index never stops the others, nor the record of a commit made.**
  Code that builds or optimizes several indexes collects the failures
  (`FailedBuild`, `OptimizeReport::failed_indexes`), records each index's status
  and goes on; the statement that asked for a build returns the first.
- **Resolve a vector index's defaults before its build**
  (`index_manager::resolve_declared_vector_index`): `AUTO_SUB_VECTORS` never
  reaches the storage engine or the catalog.

## Read cut — the manifest is the commit point
- **Reads see the versions the latest manifest names** (`SnapshotManifest::tables`,
  `uni_store::storage::read_cut`), not each table's newest. `StorageManager::backend()`
  reads rows there; `head_backend()` reads newest versions.
- **A path that reads a table to rewrite it must use `head_backend()`** (compaction,
  index builds, schema evolution, restore, bulk, backfills). Reading at the cut would
  drop rows a running flush has committed but not yet published.
- **Every Lance commit must go through `LanceDbBackend` or a `DatasetCut`**, so it
  records its version. A raw `Dataset::write` / `restore()` / `create_index` elsewhere
  leaves the cut naming an older version, and the next writable open rolls it back.
- **A write outside a flush must call `StorageManager::publish_cut()` before the
  catalog depends on it** (DDL widening, index builds): other handles read it only once
  a manifest names it. Never call it from inside a flush (it returns at once there).
- **Move a read-only handle's cut only through `StorageManager::read_at`**: it
  takes the vertices' labels (`VidLabelsIndex`) along. With the cut alone, the
  handle dropped every target it knew no labels for.
- **What makes rows visible makes their labels visible first or at once.** A bulk
  load registers them in `show_load` before it releases its hold; a restore swaps
  them in with the publish of its manifest (`ReadCut::at_publish`).
- **A bulk load is shown in one step, `show_load`.** Under the gate's lock it
  releases the load's version reservation and then its key entry
  (`LoadEntry::shown`), in that order: a transaction that still excludes the load
  must be told of its keys, and one that begins after others saw it must see it.
- **A statement reads one state of the store.** A restore replaces tables, labels,
  edges, caches and the catalog one by one while `StoreStates`
  (`uni_store::storage::store_state`) is odd. A new way to run a statement takes
  its state with `settled()` before planning and checks it at the end (`whole` in
  `api/statement.rs`; a cursor per batch); a cache filled from storage compares
  the state it read under before it inserts.
- **A schema or index DDL path holds `begin_change()`, a bulk publish
  `begin_load()`**, from before its first read of the catalog or before its commit
  point until it is done. A restore waits for the first and is refused by the
  second. Never take either under `flush_lock`: the restore holds its turn while it
  waits for that lock.
- **Whatever takes rows out of a published table counts up
  `SnapshotManifest::restores`** (only a restore does). A read-only handle reads
  only the rows above the last manifest's ceiling while the count stands.
- **A manifest names tables, never files.** A long name's file holds a part of
  it; `ReadCut` re-keys a table met under its file's name once the name is known
  and `stamp` leaves out one still unknown, and `save_snapshot` refuses the rest.
- **Never roll a table back mid-session on suspicion.** A version this handle did not
  write trips the fence instead; the WAL still holds the handle's unpublished commits.
- **A multi-table write that publishes its own manifest is a unit.** Flushes, bulk
  publishes and restores run their table commits under `read_cut::in_unit(manifest_id)`
  with the unit guard held until the pointer moves. Flush streams also take a
  `ReadCut::stream_ticket` at rotation (under `flush_lock`) and then `stream_lock`, so they
  commit one at a time in rotation order; bulk publishes take neither, and their (keeping)
  units are never waited for and make no table busy. Commits made outside one are loose.
  A unit's guard must travel with whatever finalizes it (a bulk re-drive's included), so
  a dropped future closes the unit.
- **Wait for background flushes with `drain_issued` or `lock_without_flushes`.** The
  first waits for the flushes begun before it, enough for "what is committed is in
  storage". The second is for a caller that needs none in flight: it holds new ones
  back until it has `flush_lock`. Never wait for `pending_flush_count` to reach zero
  without a `RotationHold`: under steady writes it does not.
- **A failed commit has no effect; only plain appends are requeued.** A WAL
  flush failure (serialize, put, fsync) drops every commit span it carried
  (`reject_unflushed`) and puts back only plain `append`s, which are already in
  main L0. A commit's durability is `WriteAheadLog::flush_commit(ticket)`, its
  own answer; never restore a failed batch wholesale, and log an L0 mutation
  only after it has applied.
- **A writable open that replays a log calls `Writer::set_aside_torn_wal_tail`
  before its first write**, primary and fork alike. A segment is a torn tail only
  while it is the last one; with the next commit behind it, it is damage in the
  middle and the store no longer opens. A failure to move it fails the open.
- **A commit no WAL holds must not be lost by a rollback at open.** Use
  `open_unit_keeping` for it (bulk), or make the recovery that completes it record it.

## Single writer and hybrid lineage — invariants
- **Every catalog write is a compare-and-swap from the version this handle last read
  or wrote** (`catalog/latest`, schema, named snapshots, fork registry, WAL claim,
  lease). A lost swap trips the fence; a write that failed without a verdict is
  remembered and adopted if later found stored. Never add a plain `put` of one.
- **State in memory changes after the store did.** Change a draft, write it, then
  swap it in (`ForkRegistryHandle::publish`, `LocyRulePersister::transact`,
  `SchemaManager::transact`, the scheduler's `schedule` / `cancel`). Mutating first
  left a fork, a rule or a job that the failed call said was not made.
- **Never write `catalog/wal_claim.json`, `wal_id.json` or `writer_lease.json`
  directly**: go through `wal_lineage` and `lease`.
- **A read-only handle writes nothing**: its fence starts tripped, and fork
  create/drop on it fail with `ReadOnly`. Do not add a write path that skips the fence.
- **Background jobs check the fence with `check()`, never `is_tripped()`**: only
  `check()` evaluates the lease deadline.

## Index prefilters and derived columns — invariants
- **A candidate prefilter must be a superset.** The inverted-index and JSON
  full-text prefilters (`CandidatePrefilter` in `df_graph/scan.rs`) narrow a
  scan to candidate vids and leave the predicate above the scan. A change to
  either index may add candidates (stale terms, case folding, the
  `OVER_CAP_TERM` posting) but never drop a match: union the unflushed rows,
  and skip the prefilter where the index cannot vouch for the view (a
  transaction or pinned snapshot, a fork).
- **A JSON full-text index's `__jfts_<column>` text is computed at batch build,
  never stored in L0** (`VertexDataset::build_record_batch_with_timestamps`),
  so the content UID hashes the row as written. Backfill it in storage before
  the catalog registers the column.
- **Index key columns (`__key_*`) are derived, like `__jfts_`.** They are
  computed at every label-table batch build (`index_keys::derive`), never
  stored in L0, never hashed into the content UID, and never read back as
  properties. Their storage is filled before the catalog registers them, and
  a fork's branch is widened with `AllNulls`. Never rewrite a table to fill
  them inside a flush or on a fork: upgrades run at writable primary open
  (`upgrade_keyed_indexes`).
- **The engine alone fills `_gen_*` and `__fde_*`.** The writer checks the
  caller's names first and derives these columns afterwards, on every route
  (`Writer::fill_generated_columns`, `materialize_fde_columns`). A path that
  reads a row to write it again calls `drop_engine_columns` on it; never
  exempt a declared name from `check_written_property_names`. They are not
  hashed into the content UID.
- **A key bound is a superset and goes to the Lance SQL only.** Every bound
  admits NULL keys (`(bound) OR col IS NULL`), since unflushed or
  undeterminable rows have none; the original predicate stays as the scan's
  Arrow filter and in the `Filter` above. No key bound on a pinned view (a
  transaction's included) or a fork. A key may admit more rows than the
  predicate, never fewer.
- **A search widens only through `search_latest_row_versions`, and asks for `k`
  plus the shadowed rows** (`shadowed_vids`, `shadow_count`). What drops hits
  after the backend cut its answer counts them into the fetch; no fixed factor or
  cap bounds it. The backend must return the best `fetch` rows, over all parts of
  an index together. `vector_search::visible_rows` holds every search kind to a
  brute-force oracle: add a new kind there.
- **An index name names one index, of any kind.** `Schema::index_name_clash`
  refuses an index (scalar, vector, full-text, inverted, sparse or JSON
  full-text) whose name another index holds with another kind, label or
  property list; re-declaring the same index is not a clash. Made-up names
  clash too: `fts_A_B_c` is the index on `A(B_c)` and on `A_B(c)`. Check
  "already recorded" for a scalar index with `records_scalar_index` (name,
  label and properties), never by name alone: a name-only check let a refused
  type in as "recorded".
- **An update of a flushed vertex keeps its stored `created_at`**:
  `Writer::write_vertex_row` carries it into the L0 row (batched for SET/REMOVE
  through `carry_stored_created_at`). Do not stamp an update with `now` when no
  buffer knows the vertex.
- **A label table holds a live row exactly for the vertices that carry the
  label.** `MATCH (n:L)` reads that table alone, and so do the writes on what it
  finds. Whatever changes the labels of a flushed vertex appends a tombstone to
  the table of every label it left, asked of storage and not of the write set;
  never make it depend on what else was written in the same window.

## Expression identity — invariant
- **An expression is never identified by the text it is shown as.**
  `Expr::to_string_repr` writes `(a + b) * c` as `a + b * c` and `1.0` as `1`;
  two aggregates of one text were one column. Compare with `Expr::is_same`, key
  by `Expr::identity`, and name the column of a plan that holds the value with
  `Expr::column_name`, which no variable or property can have
  (`check_source_patterns.py`, rule `expression-text`). What an expression above
  an `Aggregate` reads of it goes through `over_groups`.

## What an expression reads — invariant
- **Ask with a scope: `uni_cypher::visit::reads_of(expr, scope)`**, before a filter
  is moved, a column dropped or a value folded. `Expr::free_variables` leaves out
  what a subquery or a pattern comprehension reads and says so in `complete`; its
  `names` alone moved `EXISTS { (y)-->() }` below the step that binds `y`.
  `reads_only` asks whether an expression reads nothing else, `unbound_name` finds a
  name to refuse (`check_source_patterns.py`, rule `free-variables`).
- **A value with a subquery reads the graph**, whatever it names: it never moves
  before a write, nor into a scan or a walk.

## Write targets — invariant
- **A write that cannot be done is an error, never a row that is skipped.** `SET`,
  `REMOVE`, `DELETE` and the `SET`s of a `MERGE` are checked in the planner by one
  function each (`validate_set_item`, `validate_remove_item`,
  `validate_delete_item`), in the body of a `FOREACH` too. The executor takes a
  target with `property_target` and the properties of a pattern with
  `pattern_properties` (`check_source_patterns.py`, rule `write-target`). Only a null
  target is no target.

## Constraint keys — invariants
- **`uni_store::runtime::constraints` alone decides which key a row has and
  whether it is taken**, for single writes, batches, bulk loads, relabels, WAL
  recovery and declarations over existing rows. Do not build a key, compare key
  values or count matching rows elsewhere (`check_source_patterns.py`, rule
  `constraint-key`).
- **A candidate source is a superset; the comparison decides.** A storage filter,
  a buffer index or `KeyCandidates` may name too many entities, never too few: a
  key a filter cannot express is looked up in memory, not treated as absent.
- **Whatever adds rows without L0 must add their keys** to `KeyCandidates`, before
  the first table is published and again after the last one, before the rows are
  shown (`BulkWriter::offer_held_keys`), or invalidate the maps (restore, re-driven
  load). Compacted edges can be found no other way.
- **A write that gives a key up records it** (`KeySlot::Vacant`, through
  `key_slots` and `record_*_keys`), so a commit frees the key in the main buffer.
- **A statement is checked once, when it ends**, on the rows it leaves
  (`Writer::check_statement_writes`), never as each clause writes: a later clause
  may complete a row or move a key. A new way to run a writing statement opens
  `StatementScope::writing` on the buffer and calls the check before the scope
  closes and before it hands out a row; a new constraint defers through
  `L0Buffer::defer_*` and is checked there.
  `constraint_keys::statement_end` runs every rule over every shape of write.
- **A key can have several holders until the statement ends.** Read them all
  (`KeyIndex::holders`); one holder alone is not the answer.
- **Pending buffers have no plain iterator.** Ask `L0Chain` (`find`,
  `vertex_labels`) for what holds now; `PendingBuffers::oldest_first` is only for
  laying newer state over older.

## CRDTs — invariants
- **A removal ends the merge.** A CRDT merges with older values only down to the
  newest layer or row without one. In L0 that is `vertex_removals` /
  `edge_removals`, which outlive the null once a new value replaces it; in
  storage, a row without the value, which the flush writes for a property removed
  and written again in one buffer. Any new code that merges a CRDT across
  buffers, versions or WAL records must stop there.
- **Decode CRDTs only via `uni_crdt::decode`** (or `decode_with_mode`). It
  validates every type invariant (`Validate`) and applies `CrdtDecodeMode`; a
  bare `serde_json::from_*::<Crdt>` / `rmp_serde::from_*::<Crdt>` /
  `Crdt::from_msgpack` elsewhere checks syntax only, and
  `check_source_patterns.py` (rule `crdt-decode`) refuses it in non-test code.
  Writes refuse an invalid payload; reads follow `UniConfig::crdt_decode_mode`.
  A read with no configuration in reach decodes stored bytes with
  `uni_crdt::decode_stored`, which follows `uni_crdt::read_mode()`: the
  executor installs the mode around each poll of a plan and around result
  conversion. Outside a scope it is `Strict` (fail closed); never default a
  read to `Lenient`.

## Fork system — current invariants (post Phase 7)

The fork track shipped phases 0 through 7. This block captures the
*current* contract an agent needs to honor when touching fork code.
The phase-specific blocks below preserve the rationale and gotchas
from each phase for deeper context.

- **Registry single-writer rule.** Every mutation to
  `catalog/fork_registry.json`, `catalog/fork_schemas/*`,
  `catalog/fork_tombstones/*`, and `catalog/forks/{id}/id_allocator.json`
  goes through `ForkRegistryHandle`. The 2PC state machine in
  `crates/uni-store/src/fork/registry.rs` is the only writer; never
  patch the JSON files directly.
- **Reads are routed through `BranchedBackend`.** A forked session's
  `Session::query` and `Session::tx` go through the fork's branched
  backend, which chains Lance `base_paths` from the fork's branch
  up to main. Never bypass it to read fork data — the branch
  resolution is what gives the fork its isolated view.
- **A failed read of a branch goes through `BranchRead::explain`**
  (`uni_store::fork::check`), the items of a stream included, so that files
  that are not there surface as `ForkDamaged`. Keep Lance's error as the
  source (`store_utils::carrying` / `explained`), never only its text. A fork
  is never refused for damage up front: what still reads can be saved.
- **Where a fork finds an inherited index is corrected only by
  `ForkBranching::repair_inherited_indexes`**, in `UniInner::at_fork` on a
  writable handle. A failed listing is an error, never "no files".
- **`UidIndex` is NOT branch-isolated.** The shared
  `indexes/uni_id_to_vid/{label}/index.lance` dataset accumulates
  entries from both primary and fork branches. Anything that
  resolves UID → primary VID must verify the candidate via
  `MATCH (n:Label) WHERE id(n) = $vid` on a primary session. The
  `batch_resolve_primary_vids` helper in `crates/uni-fork/src/diff.rs`
  is the canonical implementation. A label undeclared on primary
  (schemaless) has no UidIndex at all — the flush registers UIDs only
  for declared labels — so that helper resolves it by a content scan
  of the label on primary instead; never treat "no index hit" as
  "absent" for such a label, or promote duplicates every primary row.
- **Diff identity is content UID, not VID.** Vertex pairing is by
  `compute_vertex_uid(label, ext_id, properties)`; edge pairing is
  by `compute_edge_uid(src_uid, dst_uid, type, properties)`. Both keys
  hash every property, so an edited row has a new UID on the side that
  edited it. VIDs on `DiffVertex` are informational. Two unrelated
  forks with overlapping VIDs still pair correctly.
- **Edited rows pair into `changed` by `(label, ext_id)`, and by id
  only under shared lineage.** `compute_diff_with_lineage` pairs an
  added and a deleted row by VID / EID only when one side is the
  other's ancestor, and only for ids below the fork-point marks
  (`ForkInfo::fork_point_vid_hwm` / `_eid_hwm`) of the fork directly
  below the ancestor: siblings, and primary's post-fork rows against a
  fork's own, reuse ids from the same high-water mark.
  `Uni::shared_lineage` derives the floors from the registry; never
  pass a `SharedLineage` for views that do not descend from one another.
  A fork created before the marks existed has zero floors (ext_id
  pairing only).
- **A fork's label index is a copy of its parent's only when just created.**
  The parent's `VidLabelsIndex` lacks the vertices the fork flushed and holds
  the parent's own under the same VIDs. `UniInner::at_fork`, once the fork's
  recoveries are done, reads again from the fork's branch what either wrote
  since the fork point (`StorageManager::follow_fork_point`), unless the
  parent's `vertices` is still at the version the fork was branched at. Without it a reopened fork lost its
  relationships of undeclared types between labeled vertices.
- **A tagged fork cannot be dropped.** Lance refuses to delete a branch
  a tag references, even forced, so `drop_fork` / `drop_fork_cascade`
  check for tags before `begin_drop` and return `ForkTagged`; nothing is
  tombstoned. Recovery leaves a Tombstoned fork in place (no
  `finish_drop`) when any branch delete fails, and logs the blocking
  tags. Lance tags are dataset-wide: every fork tag operation filters on
  the tag's branch (`BranchTag::branch`), and new tags are named
  `fork_{fork_id}_{tag}_{dataset}` while the older `fork_{tag}_{dataset}`
  is still read.
- **Promote is atomic across patterns.** `Uni::promote_from_fork`
  opens one primary transaction, runs every pattern (vertex first,
  then edge — within-call vertex inserts feed the edge endpoint
  cache), and commits once. Don't split into per-pattern
  transactions.
- **Promote flushes the fork.** `Uni::promote_from_fork` calls
  `fork.flush().await?` on the fresh fork session it opens.
  Vertices happen to be visible without flush in practice but
  edges may not be from a now-dropped earlier session — relying on
  the asymmetry would silently miss promotion targets.
- **Schema growth on primary is safe, including property
  additions.** Adding a new label or edge type on primary does not
  break existing forks. Adding a *property* to an existing primary
  label is supported as of issue #249: the DDL widens primary's
  Lance dataset with `add_columns(NewColumnTransform::AllNulls)`
  — metadata-only, no data rewrite — and then widens every live
  fork branch, because a branch is a shallow clone carrying its own
  schema copy and a read through one that lacks the column fails
  with `No field named …` from Lance's projection. Dropping and
  recreating the fork is no longer required.
  (The previous note here said such an add would "leak to primary or
  break branch read-merge". The outcome was real but the mechanism
  named was wrong — the failure is *projection*, not read-merge —
  and it was a primary-side bug, not a fork limitation: primary
  wedged too.)
- **A `NOT NULL` property declared on a populated label or edge type
  is stored nullable and enforced forward.** Pre-existing rows have no
  value for it and cannot satisfy the constraint; `SchemaBuilder::property`
  defaults to `NOT NULL`, so rejecting would break the most common
  builder call. The column is stored nullable (`PropertyMeta::nullable`)
  and the declaration is recorded as `PropertyMeta::required_for_writes`;
  every write check reads `PropertyMeta::required_on_write()`, never
  `nullable` alone, so every write after the declaration (insert or
  update) must supply the value. Only a fork's view of a property its
  parent declared after the fork clears the flag (the fork did not
  declare it; promote is held to it by primary).
- **Every catalog change that alters a label's property set must
  widen storage before the property enters the live catalog** — not
  merely before its own `SchemaManager::save`, because any commit's
  `save_if_dirty` persists a dirty catalog. Storage first,
  catalog second: a Lance column the catalog does not know about is
  invisible and harmless, while a catalog column Lance lacks is a
  hard read failure — and there is no WAL record for schema DDL, so
  ordering is the only recovery lever. This is deliberately the
  opposite of the index path's order, which is how an index can end
  up recorded `Online` with no artifact on disk.
- **DDL is built on a draft and published only after storage widening
  and save succeed.** Every DDL entry point (`SchemaBuilder::apply`,
  `load_schema`, the `uni.schema.*` procedures, the Cypher DDL executor)
  goes through `SchemaManager::transact`: its closure mutates a
  `SchemaDraft`, `widen` gets the draft's `SchemaChangeSet`, the draft
  is saved (CAS), and only then replaces the live catalog. An `Err`
  anywhere leaves the live catalog and `schema_version` untouched, so a
  later commit's `save_if_dirty` cannot persist half a DDL (#366 K1).
  Validation runs on the draft before any label table is written: a new
  label's backfill runs only after its catalog save, so a refused or
  crashed declaration leaves no orphan `vertices_{label}` table for a later
  declaration to misread ("expected Int64 but found LargeBinary").
  Never mutate the live catalog and then fail; the direct
  `SchemaManager` mutators are for non-DDL bookkeeping (index build
  status, schemaless interning, conformance) and the fork overlay path.
- **A property is renamed or dropped only through `Writer::change_property`**,
  which changes the stored rows with the catalog, in the turn of a restore.
  Its tables change before the catalog names them, so an intent
  (`catalog/property_change_intent.json`) lets the next open finish or undo it
  (`recover_interrupted_change`). A new place that stores properties by name
  must be added to `property_change::change_tables`. A label and an edge type
  of one name share their properties: handle both, never pick one kind by name
  (what is declared about a node comes from `Schema::label_properties` /
  `typing_labels`, not `schema.properties` by the name of a label that may be
  undeclared)
  (`StorageManager::property_tables_for`). It is refused while any
  fork exists: a branch keeps the columns it was created with. It and a
  restore run in a task of their own (`runtime::attended`): from
  `Caller::begin` on they do not stop for a deadline, a cancel or a dropped
  future. Nothing else may replace the state of the store in its caller's future.
- A fork's merged view (`with_overlay`) refuses both `transact` and
  `save`: it shares primary's catalog path, and saving it wrote the
  fork's view over primary's catalog file (Cypher DDL and index DDL on
  a forked session did exactly that). The executor refuses index DDL on
  a forked session up front. Index creation is DDL too:
  `IndexManager::record_index` transacts a new definition, and applies
  in place only a build-status update of an index the catalog already
  records (the flush records those, and must not take the DDL order).
- **Fork-local index files live under the fork's branch.** Drop
  and `drop_fork_cascade` clean them up automatically — never
  special-case index file deletion in the fork drop path.
- **`UidIndex` registers UIDs from forks too,** which is why every
  Phase 5 fusion type and every Phase 6/6b promote dedup uses
  `batch_resolve_primary_vids` rather than raw `UidIndex::get_vid`.
- **Schemaless edge types are identified by NAME across a fork's
  lifetime, never by id.** A schemaless id (bit 31 set) comes from the
  in-memory `SchemalessEdgeTypeRegistry`; a fork's registry lives in its
  merged schema, which is never saved, and is rebuilt on every open from
  primary's *current* registry — where the fork's old id may since name
  a different type. So: (1) `SchemaDelta.added_schemaless_edge_types`
  records every name the fork interned (written after each fork commit
  and after the fork's WAL replay, via
  `ForkScope::record_schemaless_edge_types` →
  `ForkRegistryHandle::update_schema_overlay`), and `with_overlay`
  re-interns them, assigning fresh ids; (2) WAL replay
  (`Writer::remap_replayed_edge_types`) re-derives every replayed edge
  mutation's type id from the record's type name — `InsertEdge` and
  `DeleteEdge` both carry `edge_type_name` — on primary too, whose open
  then saves the catalog if replay interned a name.
- **Fork candidate datasets include schemaless edge types.**
  `fork_candidate_dataset_names` lists `deltas_/adjacency_{type}_*` for
  declared *and* schemaless edge types. A schemaless type's tables left
  unbranched at fork creation made the fork read primary's live table
  (post-fork primary edges leaked in) and branch it at primary's
  current version on the fork's first write.
- **A label primary declares after a fork was created is migrated at
  the fork's next open.** The fork's rows of it were written schemalessly
  into its branch of the main table; once the merged schema declares it,
  reads go to the label table, which the fork has not branched. A
  writable open backfills the fork's own branch of each such label table
  (`migrate_post_fork_labels`, labels with `created_at` at or after the
  fork's and no fork branch); a read-only view, which cannot write, drops
  them from its never-saved merged schema and reads them as schemaless
  (`read_post_fork_labels_schemaless`). Never read such a label through an
  unbranched label table on a fork.
- **A reopened fork resumes its version floor from its own snapshot.**
  `UniInner::at_fork` starts the fork writer at
  `max(fork_point_version_hwm, fork_latest.version_high_water_mark + 1)`.
  Starting at the fork point alone let a reopened fork stamp a write at or
  below a version it had already flushed, so a delete or update of a
  fork-flushed row lost to the older row (declared and schemaless alike).
- **A schemaless edge type name is provisional until committed.** The
  per-row write path interns it into the shared registry (the id is shared
  at once, so concurrent writers converge), but it is listed and saved only
  once an edge of its type is committed: a commit's merge, a main-L0 write,
  WAL replay and `with_overlay` publish it. Never delete a name on
  rollback (another open transaction may hold its id), and use
  `SchemalessEdgeTypeRegistry::all_names` where a type a running
  transaction may still commit must be covered (fork dataset candidates).
- **A fork's writer gets the Xervo runtime, as primary's does.**
  `UniInner::at_fork` calls `set_xervo_runtime` on the fork writer before
  its WAL replay. Without it, fork writes to an auto-embedded label fail
  with "runtime not configured" while fork reads work.
- **Values a writer fills in must be in their declared form.** The flush
  hashes the L0 property map into the content UID it registers, and
  `compute_vertex_uid` renders a `Vector` as its width but a `List` as its
  numbers. A path that inserts a property itself (auto-embed, derived
  columns) must insert `Value::Vector` / a list of `Value::Vector`, not
  float lists, as `to_declared_form` does for Cypher writes; otherwise the
  UID never matches the stored row and promote duplicates the vertex and
  skips edges to it.

## Fork invariants (Phase 2)
- **Registry edits go through `ForkRegistryHandle`.** Never write `catalog/fork_registry.json`, `catalog/fork_schemas/*`, `catalog/fork_tombstones/*`, or `catalog/forks/{fork_id}/id_allocator.json` directly — the 2PC state machine assumes single-writer access through the handle.
- **Fork creation must not hold any global lock during `lance_branch::create_branch`.** The registry mutex covers metadata PUTs only. Spec §10 requires fork creation not to block primary.
- **`lance::Dataset::create_branch` is not idempotent** at the same `parent_version`. Recovery must call `lance_branch::delete_branch` (force-delete wrapper) before re-attempting. Day 1 spike confirmed this contract.
- **`lance_branch::{create_branch, delete_branch}` alone make and delete branches off main; they pin first and unpin last.** A pin is a Lance tag on main, `fork::pin_name(branch)`, at the version the branch starts from. Version cleanup keeps tagged versions; the branch itself it recognizes only by the path it was made under, as text. A pin that stands at another version is moved only by the pass over existing forks. `create_branch_from` makes none: the ancestor's pin covers its files. Verified by `fork_point_pins` and `lance_branch_retention.rs`.
- **Old versions are deleted only in `LanceDbBackend::prune_old_versions`**, which skips the table while a branch without a pin may read files of it.
- **Whoever reads a table's version to branch from it holds `StorageBackend::hold_cleanup` from before that read until the branch exists.** The method has no default body: a wrapper of the backend forwards it.
- **Listing and deleting refs of a table takes its `RefLocks` lock**: Lance lists the refs and then reads each, and fails on one deleted in between. Making a ref takes none.
- **Pins for forks of earlier releases are made at the first writable open, before background compaction starts** (`recovery::pin_fork_points`, recorded in `ForkRegistryFile::fork_points_pinned`). Nothing that can clean up may start earlier.
- **A drop deletes `recovery::branches_to_delete`**, not `ForkInfo::datasets` alone: a crash may leave a branch that was not recorded.
- **A local path becomes a store's address only through `location::real_dir`** (absolute, links resolved). It must not take effect without the pins: on its own it changes the address of stores opened through a link.
- **Per-fork allocator** lives at `catalog/forks/{fork_id}/id_allocator.json` and is bootstrapped from primary's in-memory HWM at fork creation. Never let it start at 0 against a non-empty primary — Lance read-merge would shadow the fork's writes.
- **Per-fork WAL** lives at `wal_forks/{fork_id}/`, NOT under `wal/` — that prefix collides with primary's listing under recursive `ObjectStore::list`. See `crates/uni-store/src/fork/wal.rs` rustdoc.
- **Same-fork sessions share an `Arc<UniInner>`** via `UniInner.fork_inners` (cached as `Weak`). A commit on one session is immediately visible to siblings — preserve this when refactoring `ForkBuilder::build` or `Uni::drop_fork`.
- **`Uni::drop_fork` must check `inflight_tx_count` before `begin_drop`.** The registry transition to Tombstoned cannot be cleanly rolled back; surfacing `ForkInflightTx` early is the contract. The counter is on `UniInner` and paired with `Transaction::new` / `Transaction::drop` (incremented and decremented unconditionally).
- **On-the-fly fork dataset creation must keep main empty.** `BranchedBackend::ensure_branch_for_new` materializes an empty parent on `main`, branches from it, then writes the actual batches to the branch. Calling `create_dataset_then_branch` directly with the batches would leak fork data into primary's view.
- **The postings of inverted and sparse indexes are not branched, and only primary writes them.** An `IndexManager` comes from `StorageManager::index_manager()` or `rebuild_index_manager()` (which may rewrite a table on a fork too), never from `IndexManager::new` (`check_source_patterns.py`, rule `fresh-construction`): one built by hand did not know that it served a fork. No read on a fork uses them either: sparse search and an `ANY(.. IN ..)` filter scan the fork's rows.
- **A fork's queue of background index rebuilds is its own**, `catalog/forks/{fork_id}/index_rebuild_state.json`; primary's list stays `index_rebuild_state.json`.
- **Forks are not compacted.** Long-lived heavy-write forks should be `drop_fork`-and-recreate. The `uni_fork_l1_flushes` gauge plus `fork_fragment_warn_threshold` warn surface the risk operationally.
- **Fork-local schema additions go through `Session::fork_schema()`.** Never call `SchemaManager::save()` from a fork code path — the fork's `SchemaManager` shares primary's `path` and `store` (per `with_overlay`'s implementation), so a `save()` would overwrite primary's `catalog/schema.json` with the fork's merged view. Persistence for fork-local additions goes via `catalog/fork_schemas/{fork_id}.json` through `ForkRegistryHandle::update_schema_overlay`.
- **`StorageManager::at_fork_with_schema` must receive the merged schema.** `at_fork` (no-schema variant) clones primary's `schema_manager` into the fork's storage, which means `uni-query`'s strict-schema check sees primary's view, not the fork's. Always use `at_fork_with_schema(scope, merged_schema)` from `UniInner::at_fork` so the fork's storage and its `UniInner` share the same `Arc<SchemaManager>` and a fork-local `add_label` is visible to subsequent writes.

## Fork invariants (Phase 6b — diff & promote)
- **Diff identity is content-addressed UID, not VID.** `compute_diff` in `crates/uni-fork/src/diff.rs` (driven from `crates/uni/src/api/fork_admin.rs`) buckets vertex rows by `compute_vertex_uid(label, ext_id, properties)` and edge rows by `compute_edge_uid(src_uid, dst_uid, type, properties)` — siblings off the same parent and totally unrelated forks compare correctly even when VIDs collide. `DiffVertex.vid` survives as an informational `Option<Vid>`; never pair on it outside a `SharedLineage` (ids pair only below the fork-point marks, and only when one side is the other's ancestor — see the current-invariants block).
- **Promote runs inside one primary transaction.** `Uni::promote_from_fork` opens a single `Session::tx()` against primary, runs every pattern, and commits at the end. Partial-failure semantics inherit from the underlying tx — a failure on pattern N rolls back patterns 1..N-1. Don't refactor into per-pattern transactions without preserving that atomicity.
- **Promote dedup covers unflushed primary rows.** `batch_resolve_primary_vids` resolves through the flushed UidIndex, then looks up the UIDs it missed by a content scan of the label on primary (`resolve_primary_vids_by_scan`), which reads L0. Without the scan, a vertex primary committed after the fork point but has not flushed is promoted again as a duplicate.
- **Edge endpoints must exist on primary at edge-promote time.** `run_promote` checks the `just_inserted` cache (vertices added earlier in the same call) before falling back to `batch_resolve_primary_vids` (`crates/uni-fork/src/diff.rs`) (UidIndex + Cypher MATCH-by-VID verify on primary). Fork-only endpoints surface as `edges_skipped_no_endpoint`; mix `PromotePattern::label(...)` and `PromotePattern::edge_type(...)` in one call to promote endpoints together with their edges.
- **The shared `UidIndex` is not branch-isolated.** Both primary and the fork write UID→VID entries into the same Lance dataset under `indexes/uni_id_to_vid/{label}/index.lance`. `get_vid` returns *any* registered VID (fork or primary), so always verify via `MATCH (n:Label) WHERE id(n) = $vid` on a primary session before treating the result as a primary endpoint. The helper `batch_resolve_primary_vids` (`crates/uni-fork/src/diff.rs`) does this round-trip; route every primary UID lookup through it.
- **Promote flushes the fork before scanning.** `Uni::promote_from_fork` calls `fork.flush().await?` immediately after opening the fresh fork session. Without this, edges committed via a now-dropped earlier fork session aren't visible to the new session's read path. Vertices happen to be visible without flush in practice, but edges depend on it — relying on that asymmetry would silently miss edge promotion targets.
- **Diff and promote see schemaless types.** `compute_diff` scans the union of each side's declared labels/edge types and those discovered in data (`MATCH (n) RETURN DISTINCT labels(n)`, `MATCH ()-[r]->() RETURN DISTINCT type(r)`); `edges_skipped` counts over the same set. Note `MATCH (n) UNWIND labels(n) AS l …` returns no rows today — use the `RETURN DISTINCT labels(n)` form.
- **Promote's gate runs before opening the tx.** A target is accepted when declared on primary, or undeclared on both sides (schemaless — the promote sink, `ForkPromoteSink for Transaction`, inserts it schemalessly through crate-private paths; the public `bulk_insert_*` stay strict). A label / edge type the fork *declared* in its overlay but primary lacks is refused with `UniError::LabelNotFound` / `EdgeTypeNotFound`, since promoting it schemalessly would silently drop the declaration: `db.schema().label(...).apply()` it on primary first.

## Fork invariants (Phase 5b — vector + FTS fork-local fusion)
- **Per-branch vector + FTS index builds use Lance's native API.** Confirmed by the Phase 5b spike (`crates/uni-store/src/backend/lance_branch.rs::tests::phase5b_spike_per_branch_vector`): `Dataset::create_index` against a branch-checked-out dataset writes a branch-local vector index — main sees zero, branch sees one. Same pattern as Phase 5a's scalar BTree spike. FTS uses the same `IndexType::Inverted` path as primary's `IndexManager::create_fts_index` (with `InvertedIndexParams::default` — `ScalarIndexParams::for_builtin(Inverted)` is missing the required `base_tokenizer` field and will fail).
- **`BranchedBackend::vector_search` and `full_text_search` route through the fork's branch when one exists.** Phase 5b lifted the Phase 1 stub. `lance_branch::vector_search_on_branch` and `full_text_search_on_branch` open the branch and call Lance's native nearest-K / FTS — the `base_paths` chain on the branch surfaces both fork-local and parent-inherited rows in one scan, giving fused results. When the fork has no branch for the table (label never written through the fork), the BranchedBackend falls back to primary's path.
- **`FilterExpr` pushdown is dropped on the branch path.** Phase 5b's MVP doesn't push predicates through to `lance::Dataset::scan`; the caller above re-applies. Tighten in a 5b-followup if filter pushdown shows up in benchmarks.
- **Phase 5b doesn't add bespoke `FusedVectorSearchExec` / `FusedFullTextSearchExec` operators.** Lance's per-branch reads via `base_paths` are sufficient for the MVP. The runtime fusion happens at the `BranchedBackend` layer; bespoke physical operators are reserved for the case where recall benchmarks demand an explicit two-side merge with exact rerank.
- **Planner emission for vector/FTS uses `LogicalPlan::FusedIndexScanWrapped`** — a thin wrapper variant that carries `Box<LogicalPlan>` for the original operator (`VectorKnn` or a `ProcedureCall` to `uni.vector.query` / `uni.fts.query`) plus a `kind: FusionKind`. The physical planner unwraps and recurses on `inner`; runtime behavior is identical to the unwrapped node. The wrap is purely for explain-plan and runtime-stats observability so users can see that fusion is engaged. **The CALL-style invocations land as `ProcedureCall` not `VectorKnn`** — the rewrite in `planner.rs::procedure_call_fusion_kind` matches by procedure name and the shape of the first two arguments.
- **Recall is measured at `crates/uni/tests/common/fork/fork_index_recall_bench.rs`.** Phase 5b's MVP test (n=1000+100, q=20, K=10) shows recall@10 = 1.000 because Lance falls back to brute-force on small datasets. For spec §8.2's 95% recall@K target on N=100k+ items, write a Criterion bench at `crates/uni/benches/fork_index.rs` and capture in `compliance_reports/fork_index_<date>.md` — the test scaffold is the on-ramp.

## Fork invariants (Phase 5a-impl — fork-local index fusion)
- **Fork-local index files live under the fork's branch directory.** Confirmed by the Phase 5a spike (`crates/uni-store/src/backend/lance_branch.rs::tests::phase5a_spike_per_branch_index`): Lance writes index files branch-locally when `create_index_builder` runs against a branch-checked-out dataset. `drop_fork`/`drop_fork_cascade` cleans them up automatically — never special-case index file deletion in the fork drop path.
- **`ForkScope.fork_local_indexes` is registered ONLY after a successful build.** The `IndexRebuildManager`-style auto-builder and the manual `Session::build_fork_local_index` trigger both call `scope.register_fork_local_index` only on success; a failed build leaves the registry untouched so the trigger fires again on the next tick.
- **`VidUid` fork-local "index" is a planner marker, not a Lance file.** Lance's `base_paths` chain on the fork's branch already provides fork-first lookup semantics. The registry entry tells the planner to emit `FusedIndexScan { kind: VidUidForkFirst }`; no on-disk artifact is written. Don't add Lance build code for VidUid.
- **The planner emits `FusedIndexScan` only when the active session is forked AND `StorageManager::fork_index_exists(label, column)` returns `Some(_)`.** The rewrite happens in `uni_query::rewrite_for_fork_fusion`, called once after `planner.plan(ast)` at every query call site in `crates/uni/src/api/impl_query.rs`. Anywhere else in the codebase that constructs a logical plan from Cypher must apply the same rewrite — otherwise fork-local indexes silently won't fuse.
- **Phase 5a-impl decays `FusedIndexScan` to `Scan` in the physical planner.** This is intentional: Lance's per-branch index reads via `base_paths` produce correct fused results without bespoke physical operators. Phase 5b kept the decay: it added no bespoke physical operators (see the Phase 5b block).
- **The auto-builder (`crates/uni-fork/src/maintenance.rs`, driven from `crates/uni/src/api/fork_maintenance.rs`) only builds `ScalarBtree` for now.** `Sorted` and `VidUid` are explicit-only (manual trigger) — the auto-builder doesn't know if the user wants ORDER BY semantics or fork-first lookup semantics on a given column. Tests that need those kinds use `Session::build_fork_local_index` directly.
- **`ForkScope.fragment_counts` is in-memory only.** A process restart resets it to 0, and the trigger re-fires on the next flush. Don't try to persist it — Lance's per-fragment row counts on disk are the ground truth; the in-memory counter is a flush-time accumulator that drives the *trigger heuristic*, not the build itself.

## Fork invariants (Phase 4b — Python bindings)
- **Cross-language symmetry contract.** Any new fork API added to the Rust surface must land matching `Database` *and* `AsyncDatabase` (or `Session`/`AsyncSession`) wrappers in `bindings/uni-db/src/{sync_api.rs,async_api.rs}` plus a stub in `bindings/uni-db/uni_db/__init__.pyi`. The Phase 4b binding pairs are the template — sync calls `get_runtime().block_on(...)`, async wraps `future_into_py(...)`.
- **Fork builders return synchronously from the Python facade — only `.build()` / `.apply()` is awaitable.** This keeps the `await session.fork(name).ttl(td).build()` chain ergonomic; rebuilding the chain through awaitable factory methods (`(await session.fork(name)).build()`) confused early test users. `AsyncForkBuilder` / `AsyncForkSchemaBuilder` rely on `tokio::sync::Mutex::try_lock` to grab the wrapped session synchronously — surface a clear error if the lock is held instead of blocking.
- **Typed exception payloads use `setattr` after `create_exception!`.** PyO3's `create_exception!` macro doesn't support attribute fields; the pattern in `exceptions.rs` is to construct via `new_err(msg)` then `Python::attach(|py| err.value(py).setattr(...))` to attach typed payloads (`holder_count`, `children`, `blockers`, `current`/`max`, `name`, `stage`). Don't switch to `#[pyclass(extends=PyException)]` — it doesn't compose with the existing `create_exception!`-based hierarchy.
- **`Uni.in_memory()` returns the database directly; use `Uni.builder()` for config.** Tests and examples that need fork-config kwargs (`disable_fork_sweeper`, `max_forks`, etc.) must go through the builder — `in_memory()` skips the config plumbing.

## Fork invariants (Phase 4a — lifecycle & admin)
- **`UniConfig::disable_fork_sweeper` must be `true` in tests that race against TTL.** The sweeper runs every `fork_sweeper_interval` (default 60s) and calls `drop_fork_cascade` on any fork whose `ttl_expires_at` is in the past. Tests that don't disable the sweeper *and* set short intervals will produce flakes when timing slips. The Phase 4a TTL tests (`fork_ttl.rs`) intentionally exercise the sweeper end-to-end and use the multi-threaded tokio flavor so the sweeper makes progress.
- **`Uni::tag_fork` writes Lance tags namespaced `fork_{fork_id}_{tag}_{dataset}`** (earlier releases wrote `fork_{tag}_{dataset}`, which is still read). It flushes the fork first and errors at stage `tag` when the fork has no branched datasets. Each tag pins the fork branch's version at that point; subsequent fork writes do not move the tag. Tagged refs survive Lance compaction's GC sweep. A tagged branch cannot be deleted, so `drop_fork` refuses a tagged fork with `ForkTagged` before tombstoning: untag first. Never strip the namespace prefix when listing user-visible tags; `Uni::list_fork_tags` already does this.
- **`max_forks` budget counts Active + Pending + Tombstoned.** Tombstoned forks still hold branch state on disk until recovery completes, so counting them prevents create/drop churn from slipping past the cap.
- **Cancellation: forked sessions hold `parent_token.child_token()` — never rebuild the token from scratch in a forked-session code path.** Cancelling the parent cascades to children; cancelling a child does not affect the parent. `Session::cancel()` cancels the currently-held token and replaces it with a fresh one — to observe propagation in tests, capture token clones BEFORE calling cancel.
- **`StorageManager::pinned()` now preserves `fork_scope`.** Phase 4a lifted the Phase 1 debug_assert that forbade pin+fork. A pinned forked session reads through both the fork's branches (`fork_scope`) and at the pinned version (`pinned_snapshot`); writes are gated by `Session::is_pinned` at the API layer.

## Fork invariants (Phase 3 — nested forks)
- **`drop_fork` refuses parents with children.** Use `drop_fork_cascade(name)` to remove the whole subtree; that path pre-validates every node for `ForkInUse`/`ForkInflightTx` *before* tombstoning anything so a partial cascade never leaves orphans.
- **Nested fork branch lineage runs through `create_branch_from`, not `create_branch`.** When the parent is a forked session, `build_datasets_for_fork` reads the parent branch's version with `current_version_on_branch` and creates the child branch with `create_branch_from(uri, child, parent_branch, version)` so Lance's `base_paths` chains `child → parent_branch → main`. Never branch a nested child off main when the parent has a branch — the child would skip the parent's writes and lose snapshot isolation against post-creation parent writes.
- **`create_fork_2pc` auto-flushes the parent fork's L0.** A nested child branches off the parent's Lance tip; if the parent's writes are still buffered in L0, the child sees a stale view. The flush is inside the create path, *before* `current_version_on_branch` reads the parent branch's tip. Don't remove this without an equivalent guarantee elsewhere.
- **Schema overlay composition is implicit through chained `at_fork`.** `SchemaManager::with_overlay` clones the *current* manager into a new merged snapshot, so nesting at_fork onto a fork-scoped UniInner produces `primary ⊕ parent_overlay ⊕ child_overlay` for free. `SchemaDelta::merge_atop` is available as a primitive but is not on this hot path.
