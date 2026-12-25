// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::api::statement_stack::{limits, run_statement, stack_for};
use futures::StreamExt;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use uni_common::core::names::as_written;
use uni_common::{Result, UniConfig, UniError};
use uni_query::{
    ExplainOutput, LogicalPlan, ProfileOutput, QueryCursor, QueryMetrics, QueryResult,
    ResultNormalizer, Row, Value as ApiValue,
};

/// Normalize backend/planner error text into canonical Cypher/TCK codes.
///
/// This keeps behavioral semantics unchanged while making error classification
/// stable across planner backends.
fn normalize_error_message(raw: &str, cypher: &str) -> String {
    let raw = &*as_written(raw);
    let mut normalized = raw.to_string();
    let cypher_upper = cypher.to_uppercase();
    let cypher_lower = cypher.to_lowercase();

    if raw.contains("_cypher_in(): second argument must be a list") {
        normalized = format!("TypeError: InvalidArgumentType - {}", raw);
    } else if raw.contains("InvalidNumberOfArguments: Procedure") && raw.contains("got 0") {
        if cypher_upper.contains("YIELD") {
            normalized = format!("SyntaxError: InvalidArgumentPassingMode - {}", raw);
        } else {
            normalized = format!("ParameterMissing: MissingParameter - {}", raw);
        }
    } else if raw.contains("Function count not implemented or is aggregate")
        || raw.contains("Physical plan does not support logical expression AggregateFunction")
        || raw.contains("Expected aggregate function, got: ListComprehension")
    {
        normalized = format!("SyntaxError: InvalidAggregation - {}", raw);
    } else if raw.contains("Expected aggregate function, got: BinaryOp") {
        normalized = format!("SyntaxError: AmbiguousAggregationExpression - {}", raw);
    } else if raw.contains("Schema error: No field named \"me.age\". Valid fields are \"count(you.age)\".")
    {
        normalized = format!("SyntaxError: UndefinedVariable - {}", raw);
    } else if raw.contains(
        "Schema error: No field named \"me.age\". Valid fields are \"me.age + you.age\", \"count(*)\".",
    ) {
        normalized = format!("SyntaxError: AmbiguousAggregationExpression - {}", raw);
    } else if raw.contains("MERGE edge must have a type")
        || raw.contains("MERGE does not support multiple edge types")
    {
        normalized = format!("SyntaxError: NoSingleRelationshipType - {}", raw);
    } else if raw.contains("MERGE node must have a label") {
        if cypher.contains("$param") {
            normalized = format!("SyntaxError: InvalidParameterUse - {}", raw);
        } else if cypher.contains('*') && cypher.contains("-[:") {
            normalized = format!("SyntaxError: CreatingVarLength - {}", raw);
        } else if cypher_lower.contains("on create set x.")
            || cypher_lower.contains("on match set x.")
        {
            normalized = format!("SyntaxError: UndefinedVariable - {}", raw);
        }
    }

    normalized
}

/// Convert a parse error into `UniError::Parse`.
pub(crate) fn into_parse_error(e: impl std::fmt::Display) -> UniError {
    UniError::Parse {
        message: e.to_string(),
        position: None,
        line: None,
        column: None,
        context: None,
    }
}

/// Refuse a statement that references parameters the caller did not supply,
/// naming every one of them.
///
/// openCypher raises `ParameterMissing` at compile time, before any row is
/// read; the error reports the whole set (`Expected parameter(s): a, b`).
/// Checked from the statement text rather than at first evaluation, which
/// would name only the first parameter it happened to reach, and none at all
/// for one in a branch no row evaluated.
pub(crate) fn check_parameters(names: &[String], is_bound: impl Fn(&str) -> bool) -> Result<()> {
    let missing: Vec<String> = names.iter().filter(|n| !is_bound(n)).cloned().collect();
    if missing.is_empty() {
        Ok(())
    } else {
        Err(UniError::ParameterMissing { names: missing })
    }
}

/// Convert a planner/compile-time error into the appropriate `UniError` type.
///
/// A typed engine error behind `e` (raised as a `UniError` or an option
/// refusal and carried as an error source through every layer that added
/// context) is returned as its own variant. Otherwise the text decides:
/// errors starting with "SyntaxError:" are parse/syntax errors, all others
/// query/semantic errors (CompileTime).
pub(crate) fn into_query_error<E>(e: E, cypher: &str) -> UniError
where
    E: std::fmt::Display + Send + Sync + 'static,
{
    if let Some(typed) = uni_query::typed_error::recover(&e) {
        return typed;
    }
    let msg = normalize_error_message(&e.to_string(), cypher);
    // Errors containing "SyntaxError:" prefix should be treated as syntax errors
    // This covers validation errors like VariableTypeConflict, UndefinedVariable, etc.
    if msg.starts_with("SyntaxError:") {
        UniError::Parse {
            message: msg,
            position: None,
            line: None,
            column: None,
            context: Some(cypher.to_string()),
        }
    } else {
        UniError::Query {
            message: msg,
            query: Some(cypher.to_string()),
        }
    }
}

/// Convert an executor/runtime error into the appropriate `UniError` type.
///
/// A typed engine error behind `e` is returned as its own variant (see
/// [`into_query_error`]). The rest are conditions the operators raise as
/// text, classified here: a GraphCompute guest's tagged incompleteness (a
/// guest plugin can return only a code and a message), a cooperative abort
/// or resource refusal ([`classify_limit_refusal`]), a `TypeError:` from
/// expression evaluation, and a `ConstraintVerificationFailed:` report. All
/// other executor errors remain `UniError::Query`.
///
/// `timeout` is the effective `query_timeout` for the statement. The lower
/// layers signal an elapsed deadline with a bare `anyhow!("Query timed out")`
/// and cannot know the budget they blew, so it is reattached here.
fn into_execution_error<E>(
    e: E,
    cypher: &str,
    timeout: std::time::Duration,
    max_mem: usize,
) -> UniError
where
    E: std::fmt::Display + Send + Sync + 'static,
{
    if let Some(typed) = uni_query::typed_error::recover(&e) {
        return typed;
    }
    classify_execution_text(&e.to_string(), cypher, timeout, max_mem)
}

/// Map a streaming-execution error into the appropriate `UniError`.
///
/// Mirrors [`into_execution_error`], including its cancellation and timeout
/// arms. Those arms were previously absent on the grounds that only the
/// cursor's own guard in [`UniInner::build_guarded_cursor`] could raise an
/// abort, and it raises one already typed. That held solely because
/// `GraphExecutionContext` carried no deadline or token, so no operator-level
/// `check_timeout` could fire; once #207 plumbed them through, an operator
/// aborting mid-stream reached this function and was reported as a generic
/// `UniError::Query`. Both now share [`classify_execution_text`].
fn into_stream_error<E>(
    e: E,
    cypher: &str,
    timeout: std::time::Duration,
    max_mem: usize,
) -> UniError
where
    E: std::fmt::Display + Send + Sync + 'static,
{
    into_execution_error(e, cypher, timeout, max_mem)
}

/// The text classification of [`into_execution_error`], for an error with no
/// typed engine error behind it.
fn classify_execution_text(
    raw: &str,
    cypher: &str,
    timeout: std::time::Duration,
    max_mem: usize,
) -> UniError {
    let msg = normalize_error_message(raw, cypher);
    if let Some(detail) = uni_common::GraphComputeIncomplete::from_tagged_message(&msg) {
        UniError::GraphComputeIncomplete {
            detail: Box::new(detail),
        }
    } else if let Some(refusal) = classify_limit_refusal(&msg, timeout, max_mem) {
        refusal
    } else if msg.contains("TypeError:") {
        UniError::Type {
            expected: msg,
            actual: String::new(),
        }
    } else if msg.starts_with("ConstraintVerificationFailed:") {
        UniError::Constraint { message: msg }
    } else {
        UniError::Query {
            message: msg,
            query: Some(cypher.to_string()),
        }
    }
}

/// Peel a `VERSION AS OF` / `TIMESTAMP AS OF` wrapper off a parsed query.
///
/// Resolving the spec is the API layer's responsibility: both
/// `QueryPlanner::plan_with_scope` and the expression rewriter declare a
/// `Query::TimeTravel` that reaches them `unreachable!`, since neither can
/// open a snapshot. Every terminal that parses Cypher must therefore split
/// first and re-dispatch against a pinned instance.
///
/// This exists as a named function rather than an inline `match` because it
/// was inlined at two call sites and simply absent from three others, and the
/// three that omitted it panicked.
fn split_time_travel(
    ast: uni_cypher::ast::Query,
) -> (uni_cypher::ast::Query, Option<uni_query::TimeTravelSpec>) {
    match ast {
        uni_cypher::ast::Query::TimeTravel { query, spec } => (*query, Some(spec)),
        other => (other, None),
    }
}

/// Internal helper columns a plan emits beside the projected ones.
///
/// A traversal row carries `b._vid`, `b._labels`, `b.name` next to the `n` the
/// user asked for. These names are the fingerprint of the guessing path below
/// having been handed rows it cannot name.
const INTERNAL_COLUMN_SUFFIXES: [&str; 6] = [
    "._vid",
    "._labels",
    "._eid",
    "._type",
    "._all_props",
    ".overflow_json",
];

/// The columns of a result, in order.
#[derive(Clone, Debug)]
struct ResultColumns {
    /// What the rows of the plan call them.
    keys: Arc<Vec<String>>,
    /// What the statement calls them, as the caller sees them.
    names: Arc<Vec<String>>,
}

impl ResultColumns {
    fn new(keys: Vec<String>) -> Self {
        let keys = Arc::new(keys);
        let written = |key: &String| matches!(as_written(key), std::borrow::Cow::Borrowed(_));
        let names = if keys.iter().all(written) {
            Arc::clone(&keys)
        } else {
            Arc::new(
                keys.iter()
                    .map(|key| as_written(key).into_owned())
                    .collect(),
            )
        };
        Self { keys, names }
    }
}

/// Determine the output column order for a result set.
///
/// Uses the planner's projection order when available; otherwise falls back to
/// the first row's keys, sorted for deterministic output. An empty result set
/// yields no columns.
///
/// # Errors
///
/// Returns [`UniError::Query`] when the projection order is unknown *and* the
/// rows carry internal helper columns. That combination is never a valid
/// answer: the guess would order `b._labels` ahead of `n` and the caller,
/// which reads column 0, would receive the label list instead of the node
/// (#190). Failing here is the loud version of a defect that was silent for as
/// long as this function was allowed to guess.
fn columns_for_results(
    results: &[HashMap<String, ApiValue>],
    projection_order: Option<Vec<String>>,
) -> Result<ResultColumns> {
    if results.is_empty() {
        Ok(ResultColumns::new(vec![]))
    } else if let Some(order) = projection_order {
        Ok(ResultColumns::new(order))
    } else {
        let mut cols: Vec<String> = results[0].keys().cloned().collect();
        cols.sort();
        if let Some(internal) = cols.iter().find(|c| {
            INTERNAL_COLUMN_SUFFIXES
                .iter()
                .any(|suffix| c.ends_with(suffix))
        }) {
            return Err(UniError::Query {
                message: format!(
                    "Plan: cannot name the result columns — no projection was found at the \
                     top of the plan, and the rows carry the internal column `{internal}`. \
                     Naming them by guesswork here would return an internal column in place \
                     of a projected one. This is a planner bug; please file an issue."
                ),
                query: None,
            });
        }
        Ok(ResultColumns::new(cols))
    }
}

/// Project per-column-name result maps into ordered [`Row`]s.
///
/// When `normalize` is set, each value passes through
/// [`ResultNormalizer::normalize_value`] so Node/Edge/Path types are produced;
/// the streaming cursor paths skip normalization (it is applied downstream).
/// Missing columns become `Null`.
fn rows_for_results(
    results: Vec<HashMap<String, ApiValue>>,
    columns: &ResultColumns,
    normalize: bool,
) -> Vec<Row> {
    results
        .into_iter()
        .map(|map| {
            let mut values = Vec::with_capacity(columns.keys.len());
            for col in columns.keys.iter() {
                let value = map.get(col).cloned().unwrap_or(ApiValue::Null);
                let value = if normalize {
                    ResultNormalizer::normalize_value(value).unwrap_or(ApiValue::Null)
                } else {
                    value
                };
                values.push(value);
            }
            Row::new(Arc::clone(&columns.names), values)
        })
        .collect()
}

/// In-memory size estimate for a result batch, counting heap bytes.
///
/// Shared by the materializing and cursor paths so the two cannot drift — the
/// cursor previously had no accounting at all, and a second copy of this
/// formula would have let the same query be accepted by one path and rejected
/// by the other.
///
/// This used to be `size_of_val(v) + 64`, which is the size of the `Value`
/// enum's *discriminant* — a constant. It ignored everything on the heap, so a
/// row of megabyte strings and a row of small integers were charged the same
/// and the figure was really a row count wearing a byte label. A limit
/// expressed in bytes has to count bytes.
fn estimate_result_bytes(results: &[HashMap<String, ApiValue>]) -> usize {
    results
        .iter()
        .map(|row| {
            row.iter()
                .map(|(key, v)| key.capacity() + ROW_ENTRY_OVERHEAD + v.approximate_bytes())
                .sum::<usize>()
        })
        .sum()
}

/// Bookkeeping charged for one column of one row: a `HashMap` entry.
const ROW_ENTRY_OVERHEAD: usize = uni_common::value::MAP_ENTRY_OVERHEAD;

/// The error both paths raise when the result-size estimate exceeds
/// `max_query_memory`.
///
/// Typed, for the reason [`query_timed_out_error`] is: a query refused for
/// cost and a query that was simply wrong must not share a class (#289).
fn memory_limit_error(estimated_bytes: usize, max_mem: usize) -> UniError {
    UniError::MemoryLimitExceeded {
        limit_bytes: max_mem,
        message: format!("result estimated at {estimated_bytes} bytes"),
    }
}

/// Classify an error that crossed the executor as a cost refusal, if it is one.
///
/// The operators signal an elapsed deadline, a cancelled token and a refused
/// memory-pool reservation as text — `anyhow!("Query timed out")`,
/// `anyhow!("Query cancelled")`, DataFusion's `ResourcesExhausted`, a `=~`
/// backtrack-limit message — and the
/// layers between flatten them further, so text is all that arrives here. The
/// budgets are reattached because the operator that tripped cannot know them.
///
/// Every executor error mapper calls this — Cypher's materializing and
/// streaming paths and the Locy engine — so a refusal is one `UniError`
/// variant whichever surface raised it. The Locy engine had no such step and
/// reported all three as `UniError::Query`, the class of a broken program
/// (#289).
pub(crate) fn classify_limit_refusal(
    msg: &str,
    timeout: std::time::Duration,
    max_mem: usize,
) -> Option<UniError> {
    // The pattern and limit travel in the message, since the UDF that hit
    // the limit is the only layer that knows them.
    if let Some((pattern, limit)) =
        uni_query_functions::java_regex::parse_backtrack_limit_message(msg)
    {
        Some(UniError::RegexBacktrackLimit { pattern, limit })
    } else if msg.contains("Query cancelled") || msg.contains("Operation cancelled") {
        Some(UniError::Cancelled)
    } else if msg.contains("Query timed out") || msg.contains("Operation timed out after") {
        Some(query_timed_out_error(timeout))
    } else if msg.contains("Resources exhausted") || msg.contains("Query exceeded memory limit") {
        Some(UniError::MemoryLimitExceeded {
            limit_bytes: max_mem,
            message: msg.to_string(),
        })
    } else {
        None
    }
}

/// The error every path raises when `query_timeout` elapses.
///
/// `UniError::Timeout`, not a `Query` carrying the words "Query timed out":
/// an elapsed deadline is exactly what the typed variant exists for, it carries
/// the budget that was exceeded, and the bindings map it to a dedicated
/// `UniTimeoutError`. The transaction builder's own timeout wrapper has always
/// produced this variant; the session surface used to disagree, so the same
/// condition surfaced as two different classes depending on which terminal the
/// caller reached for.
fn query_timed_out_error(timeout: std::time::Duration) -> UniError {
    UniError::Timeout {
        timeout_ms: timeout.as_millis() as u64,
    }
}

/// The error the cursor path raises when its cancellation token fires.
///
/// `UniError::Cancelled`, not a generic `Query` — `into_execution_error`
/// already classifies a cancelled execution that way, and the bindings map it
/// to a dedicated `UniCancelledError`. Rendering it as `Query` would collapse
/// it into the same class as every other query failure, which is the exact
/// defect fixed on the async cursor in the preceding commit.
fn query_cancelled_error() -> UniError {
    UniError::Cancelled
}

/// The cancellation sources a single statement executes under.
///
/// uni already scopes cancellation hierarchically — a forked session's token is
/// a child of its parent's, and a `Transaction`'s is a child of its session's —
/// so cancelling an outer scope is meant to abort everything running inside it.
/// A caller may additionally attach a token to one statement through
/// `.cancellation_token()`.
///
/// Those two are independent `CancellationToken`s, and `tokio_util` has no
/// combinator for "whichever fires first". Merging them would take a spawned
/// linker task plus a drop guard on every statement, so instead the places that
/// actually enforce cancellation await both directly.
///
/// **The guard is authoritative, the executor's token is an optimisation.**
/// `Executor::set_cancellation_token` accepts exactly one token and only feeds
/// `GraphContext::check_timeout`, which fires solely where an operator happens
/// to call it — no scan/join/traverse plan reaches one. It is worth setting for
/// the long-running operators that *do* check (traverse, shortest-path,
/// vector-KNN, procedure calls), but correctness comes from
/// [`Self::cancelled`], which every terminal races its execution against.
#[derive(Clone, Default)]
pub(crate) struct CancelScope {
    /// The enclosing session or transaction scope.
    scope: Option<tokio_util::sync::CancellationToken>,
    /// A token attached to this one statement by the caller.
    caller: Option<tokio_util::sync::CancellationToken>,
    /// The phased `on_execute_start` hooks this statement fires as it
    /// begins executing; `None` for internal statements.
    execute_start: Option<ExecuteStartHooks>,
}

/// Fires the registry's `SessionHook::on_execute_start` once per statement.
///
/// Carried by the statement's [`CancelScope`], which every execution
/// terminal receives, so the hook runs at the one point all of them share:
/// right before the executor starts. Clones share the `fired` flag, so the
/// commands a Locy program runs, which reuse its scope, do not fire it again.
#[derive(Clone)]
pub(crate) struct ExecuteStartHooks {
    registry: Arc<uni_plugin::PluginRegistry>,
    session_id: Arc<str>,
    fired: Arc<std::sync::atomic::AtomicBool>,
}

impl ExecuteStartHooks {
    pub(crate) fn new(registry: Arc<uni_plugin::PluginRegistry>, session_id: &str) -> Self {
        Self {
            registry,
            session_id: Arc::from(session_id),
            fired: Arc::default(),
        }
    }

    /// Run the hooks unless this statement already ran them.
    fn fire(&self) -> Result<()> {
        if self.fired.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return Ok(());
        }
        let hooks = self.registry.hooks();
        let ctx = uni_plugin::traits::hook::ExecuteContext::new(&self.session_id);
        for hook in hooks.iter() {
            if let uni_plugin::errors::HookOutcome::Reject { reason } = hook.on_execute_start(&ctx)
            {
                return Err(UniError::HookRejected { message: reason });
            }
        }
        Ok(())
    }
}

impl CancelScope {
    pub(crate) fn new(
        scope: Option<tokio_util::sync::CancellationToken>,
        caller: Option<tokio_util::sync::CancellationToken>,
    ) -> Self {
        Self {
            scope,
            caller,
            execute_start: None,
        }
    }

    /// This scope, firing `hooks` as its statement begins executing.
    pub(crate) fn with_execute_start(mut self, hooks: ExecuteStartHooks) -> Self {
        self.execute_start = Some(hooks);
        self
    }

    /// This scope for one more execution of a stored statement (a prepared
    /// query or program): its `on_execute_start` hooks fire again.
    pub(crate) fn for_execution(&self) -> Self {
        let mut next = self.clone();
        if let Some(h) = &self.execute_start {
            next.execute_start = Some(ExecuteStartHooks::new(
                Arc::clone(&h.registry),
                &h.session_id,
            ));
        }
        next
    }

    /// This scope without the enclosing session or transaction scope: only
    /// the caller's own token, for work done on the caller's behalf after
    /// the statement returned.
    pub(crate) fn caller_only(&self) -> Self {
        Self {
            scope: None,
            caller: self.caller.clone(),
            execute_start: None,
        }
    }

    /// The statement is parsed and planned and about to execute: fire its
    /// `on_execute_start` hooks (once per statement).
    ///
    /// # Errors
    /// [`UniError::HookRejected`] when a hook rejects the statement.
    pub(crate) fn begin_execution(&self) -> Result<()> {
        self.execute_start
            .as_ref()
            .map_or(Ok(()), ExecuteStartHooks::fire)
    }

    /// Resolve as soon as any source is cancelled; pend forever if there are
    /// none, so callers can `select!` on it unconditionally.
    pub(crate) async fn cancelled(&self) {
        match (&self.scope, &self.caller) {
            (Some(scope), Some(caller)) => {
                tokio::select! {
                    _ = scope.cancelled() => {}
                    _ = caller.cancelled() => {}
                }
            }
            (Some(token), None) | (None, Some(token)) => token.cancelled().await,
            (None, None) => std::future::pending().await,
        }
    }

    /// Whether any source is cancelled now: the check for work that cannot
    /// `select!` on [`Self::cancelled`] because it never yields (an
    /// in-memory Locy QUERY).
    pub(crate) fn is_cancelled(&self) -> bool {
        self.scope.as_ref().is_some_and(|t| t.is_cancelled())
            || self.caller.as_ref().is_some_and(|t| t.is_cancelled())
    }

    /// Best-effort token for the executor's in-operator checks.
    ///
    /// Prefers the caller's, which is scoped to this statement; the enclosing
    /// scope's token outlives it and would leave the executor holding a token
    /// for work it no longer runs. Only one can be installed — see the type
    /// docs for why that is an optimisation rather than the enforcement point.
    fn executor_token(&self) -> Option<tokio_util::sync::CancellationToken> {
        self.caller.clone().or_else(|| self.scope.clone())
    }

    /// Install the best-effort token on an executor.
    pub(crate) fn install(&self, executor: &mut uni_query::Executor) {
        if let Some(token) = self.executor_token() {
            executor.set_cancellation_token(token);
        }
    }
}

/// Per-statement overrides of the database's query limits.
///
/// Every Cypher terminal (`fetch_all`, `fetch_one`, `cursor`, `execute`,
/// `run`, `profile`) on every builder carries one of these down to execution,
/// and every enforcement point reads the *effective* value from it: the
/// operator-level deadline (`Executor::context_deadline` reads
/// `config.query_timeout`), the DataFusion memory pool (built from
/// `config.max_query_memory`), the outer `tokio::time::timeout`, the elapsed
/// check behind it, the post-run result-size check, and the budget an error
/// reports.
///
/// The semantics are the ones `query_with(..).fetch_all()` and the Locy
/// builders already had: an explicit value **replaces** the configured one in
/// both directions, so a builder timeout above `UniConfig::query_timeout`
/// allows a query the database setting would have stopped, and an unset value
/// keeps the configured one. Before this type existed several terminals
/// honoured an override only in the tightening direction, because the explicit
/// timeout was an outer wrapper around an execution still bounded by the
/// database setting, and some dropped `max_memory` entirely.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct QueryOverrides {
    /// Replaces `UniConfig::query_timeout` when set.
    pub(crate) timeout: Option<Duration>,
    /// Replaces `UniConfig::max_query_memory` when set (`0` disables it).
    pub(crate) max_memory: Option<usize>,
    /// Writes a record of the database's own, whose label no user declares:
    /// `UniConfig::strict_schema` does not apply to it.
    pub(crate) system_record: bool,
}

impl QueryOverrides {
    /// Overrides from a builder's two optional knobs.
    pub(crate) fn new(timeout: Option<Duration>, max_memory: Option<usize>) -> Self {
        Self {
            timeout,
            max_memory,
            system_record: false,
        }
    }

    /// The effective config for a statement run against `base`.
    pub(crate) fn apply(&self, base: &UniConfig) -> UniConfig {
        let mut config = base.clone();
        if let Some(t) = self.timeout {
            config.query_timeout = t;
        }
        if let Some(m) = self.max_memory {
            config.max_query_memory = m;
        }
        if self.system_record {
            config.strict_schema = false;
        }
        config
    }

    /// The limits a statement starting now against `base` is held to.
    pub(crate) fn limits(
        &self,
        base: &UniConfig,
        cancel: &CancelScope,
    ) -> Arc<uni_common::statement_limits::StatementLimits> {
        limits(self.timeout_or(base), self.max_memory_or(base), cancel)
    }

    /// The effective `query_timeout` against `base`.
    pub(crate) fn timeout_or(&self, base: &UniConfig) -> Duration {
        self.timeout.unwrap_or(base.query_timeout)
    }

    /// The effective `max_query_memory` against `base`.
    pub(crate) fn max_memory_or(&self, base: &UniConfig) -> usize {
        self.max_memory.unwrap_or(base.max_query_memory)
    }
}

/// Run `Executor::profile` under the same limits `fetch_all` runs under.
///
/// The profile terminals used to call `executor.profile(..)` bare: no
/// cancellation race, no wall-clock bound beyond the operators' cooperative
/// checks, and no post-run result-size check. So `.profile()` was the one
/// terminal a cancelled token or an elapsed `.timeout()` could not stop, and a
/// result `fetch_all` refused for size was returned when profiled. `config` is
/// the statement's effective config ([`QueryOverrides::apply`]).
async fn run_profile(
    executor: &uni_query::Executor,
    plan: LogicalPlan,
    params: &uni_common::Params,
    cypher: &str,
    cancel: &CancelScope,
    config: &UniConfig,
) -> Result<(Vec<HashMap<String, ApiValue>>, ProfileOutput)> {
    let timeout = config.query_timeout;
    let max_mem = config.max_query_memory;
    let exec_start = Instant::now();
    let out = tokio::select! {
        biased;
        () = cancel.cancelled() => return Err(UniError::Cancelled),
        res = tokio::time::timeout(timeout, executor.profile(plan, params)) => res
            .map_err(|_| query_timed_out_error(timeout))?
            .map_err(|e| into_execution_error(e, cypher, timeout, max_mem))?,
    };
    // `tokio::time::timeout` never fires on a future that completes in its
    // first poll; see `execute_plan_internal`.
    if exec_start.elapsed() > timeout {
        return Err(query_timed_out_error(timeout));
    }
    enforce_memory_limit(&out.0, max_mem)?;
    Ok(out)
}

/// Reject a result set whose estimated in-memory size exceeds `max_mem` bytes.
///
/// A `max_mem` of `0` disables the limit.
fn enforce_memory_limit(results: &[HashMap<String, ApiValue>], max_mem: usize) -> Result<()> {
    if max_mem == 0 {
        return Ok(());
    }
    let estimated_bytes = estimate_result_bytes(results);
    if estimated_bytes > max_mem {
        return Err(memory_limit_error(estimated_bytes, max_mem));
    }
    Ok(())
}

/// Output column names for a plan, in query order, or `None` when the plan
/// has no top-level projection.
///
/// Delegates to the planner's canonical [`projection_columns`]. This used to
/// be a second, independent copy that had no `Union` and no `Distinct` arm,
/// so those two shapes fell through to the row-key guess in
/// [`columns_for_results`] and returned an internal helper column where the
/// user asked for a node (#190).
fn extract_projection_order(plan: &LogicalPlan) -> Option<Vec<String>> {
    uni_query::query::planner::projection_columns(plan)
}

impl crate::api::UniInner {
    /// Get the current L0Buffer mutation count (cumulative mutations since last flush).
    /// Used to compute affected_rows for mutation queries that return no result rows.
    pub(crate) async fn get_mutation_count(&self) -> usize {
        match self.writer.as_ref() {
            Some(writer) => writer.l0_manager.get_current().read().mutation_count,
            None => 0,
        }
    }

    /// The planning environment of one statement on this handle.
    ///
    /// The one place the API chooses how a statement is planned: every
    /// planner the statement uses (its own, PROFILE's EXPLAIN, a prepared
    /// statement's, every subquery planned while it executes) is built from
    /// the environment returned here, so none of them can lose the plugin
    /// registry, the parameters or the statistics (#362-#365 class K3).
    ///
    /// `replacement_scans` is the session's setting
    /// (`Session::set_replacement_scans`); paths that no session owns pass
    /// `false`, the setting's default.
    pub(crate) fn planner_env(
        &self,
        params: uni_query::ParamBinding,
        replacement_scans: bool,
    ) -> uni_query::PlannerEnv {
        let fork = self.storage.fork_scope().is_some();
        uni_query::PlannerEnv {
            schema: self.schema.schema().clone(),
            plugin_registry: Arc::clone(&self.plugin_registry),
            params,
            // Read by EXPLAIN's cost estimate (#260); nothing chooses a plan
            // from it.
            cardinality: Some(Arc::clone(self.storage.cardinality())),
            // The physical planner bounds no index key on a pinned snapshot or
            // a fork (`build_indexed_property_pushdown`); EXPLAIN says the same.
            index_keys_vouched: self.storage.version_high_water_mark().is_none() && !fork,
            replacement_scans,
            // Always the statement's storage: on primary the fusion rewrite
            // still labels index-backed procedure calls for EXPLAIN.
            fork_indexes: Some(
                Arc::clone(&self.storage) as Arc<dyn uni_query::ForkIndexLookup + Send + Sync>
            ),
        }
    }

    /// The executor for one statement on this handle.
    ///
    /// A copy of the handle's executor template (writer, L0 manager, Xervo
    /// runtime, procedure registry, shared property manager and session
    /// template) with fresh per-statement state (warnings, counters, memory
    /// pool), the statement's `config`, the current custom functions and the
    /// statement's planning environment. The one place the API creates an
    /// executor; a query run on a statement's behalf is that statement
    /// executor's [`uni_query::Executor::child`].
    ///
    /// Not `child()` of the template: a child shares its parent's counters and
    /// memory pool, which is right inside a statement and wrong across them.
    pub(crate) fn statement_executor(
        &self,
        config: UniConfig,
        env: &Arc<uni_query::PlannerEnv>,
    ) -> uni_query::Executor {
        // `Clone` installs fresh warnings, counters and statement memory.
        let mut executor = (*self.executor_template).clone();
        executor.set_config(config);
        if let Ok(reg) = self.custom_functions.read()
            && !reg.is_empty()
        {
            executor.set_custom_functions(Arc::new(reg.clone()));
        }
        executor.set_planner_env(Arc::clone(env));
        executor
    }

    /// The executor for work on this handle that no statement owns (a
    /// declared trigger's after-commit action): the handle's configuration
    /// and functions, no parameters, replacement scans off.
    ///
    /// A procedure host built from components derives its inner queries'
    /// executors from it (`QueryProcedureHost::with_parent_executor`).
    pub(crate) fn background_executor(&self) -> Arc<uni_query::Executor> {
        let env = Arc::new(self.planner_env(
            uni_query::ParamBinding::bound(uni_common::Params::new()),
            false,
        ));
        Arc::new(self.statement_executor(self.config.clone(), &env))
    }

    /// Plan `ast` under `env` and apply the statement-level rewrites
    /// ([`uni_query::PlannerEnv::finish`]): fork-index fusion and CREATE/SET
    /// fusion.
    fn plan_statement(
        &self,
        env: &uni_query::PlannerEnv,
        ast: uni_cypher::ast::Query,
        cypher: &str,
    ) -> Result<LogicalPlan> {
        let plan = env
            .planner()
            .plan(ast)
            .map_err(|e| into_query_error(e, cypher))?;
        Ok(env.finish(plan))
    }

    /// [`check_parameters`] for a parsed statement, letting a semantic error
    /// win.
    ///
    /// openCypher reports a statement that is invalid regardless of parameter
    /// values (`MATCH (n $param)`: `InvalidParameterUse`) with that error, not
    /// with `ParameterMissing` (TCK `Match1` [6], `Merge1` [16]). So when a
    /// parameter is missing the statement is planned first, and a planning
    /// error other than a missing parameter is returned instead. Costs nothing
    /// when every parameter is supplied.
    pub(crate) fn check_statement_parameters(
        &self,
        ast: &uni_cypher::ast::Query,
        names: &[String],
        params: &uni_common::Params,
        cypher: &str,
    ) -> Result<()> {
        let Err(missing) = check_parameters(names, |name| params.contains_key(name)) else {
            return Ok(());
        };
        let (ast, _) = split_time_travel(ast.clone());
        let env = self.planner_env(uni_query::ParamBinding::bound(params.clone()), false);
        match env.planner().plan(ast) {
            Err(e) => match into_query_error(e, cypher) {
                UniError::ParameterMissing { .. } => Err(missing),
                semantic => Err(semantic),
            },
            Ok(_) => Err(missing),
        }
    }

    /// Parse `cypher` and refuse it if it references a parameter `params`
    /// lacks; see [`Self::check_statement_parameters`].
    pub(crate) fn parse_checking_parameters(
        &self,
        cypher: &str,
        params: &uni_common::Params,
    ) -> Result<uni_cypher::ast::Query> {
        let (ast, names) = uni_cypher::parse_with_parameters(cypher).map_err(into_parse_error)?;
        self.check_statement_parameters(&ast, &names, params, cypher)?;
        Ok(ast)
    }

    /// Refuses a time-travel statement that does anything but read, a
    /// registered procedure judged by its declared mode included.
    fn validate_time_travel(&self, ast: &uni_cypher::ast::Query, cypher: &str) -> Result<()> {
        let plugins = uni_query::PluginContext::current_or(Some(self.plugin_registry.clone()));
        uni_query::validate_read_only_with(ast, &|name| {
            crate::api::plugins::procedure_is_write(&plugins, name)
        })
        .map_err(|msg| into_query_error(msg, cypher))
    }

    /// Resolve a time-travel spec to an instance pinned at that snapshot.
    ///
    /// Every terminal that accepts `VERSION AS OF` / `TIMESTAMP AS OF` has to
    /// do this *before* planning: both the planner and the expression rewriter
    /// treat a `Query::TimeTravel` that reaches them as `unreachable!`, because
    /// resolving a snapshot is the API layer's job and neither layer can do it.
    async fn pinned_at(&self, spec: &uni_query::TimeTravelSpec) -> Result<crate::api::UniInner> {
        let snapshot_id = self.resolve_time_travel(spec).await?;
        self.at_snapshot(&snapshot_id).await
    }

    /// Explain a Cypher query plan without executing it.
    ///
    /// `params` are the query's parameters: EXPLAIN reports an index as used
    /// only when the value it is compared with can be served by it (a keyed
    /// index needs the parameter's type).
    pub(crate) async fn explain_internal(
        &self,
        cypher: &str,
        params: uni_common::Params,
        replacement_scans: bool,
    ) -> Result<ExplainOutput> {
        run_statement(
            cypher,
            &params.clone(),
            limits(
                self.config.query_timeout,
                self.config.max_query_memory,
                &CancelScope::default(),
            ),
            self.explain_internal_on_stack(cypher, params, replacement_scans),
        )
        .await
    }

    /// [`Self::explain_internal`], with the stack the statement needs.
    async fn explain_internal_on_stack(
        &self,
        cypher: &str,
        params: uni_common::Params,
        replacement_scans: bool,
    ) -> Result<ExplainOutput> {
        let ast = uni_cypher::parse(cypher).map_err(into_parse_error)?;
        let (ast, tt_spec) = split_time_travel(ast);

        if let Some(spec) = tt_spec {
            // Plan against the pinned instance, not the live one. Stripping the
            // spec and explaining the current version would answer a different
            // question than the caller asked -- quietly, which is worse than
            // the panic this replaces.
            //
            // Read-only validation is deliberately *not* applied, matching the
            // non-time-travel explain path: EXPLAIN never executes, so
            // describing a write plan is legitimate introspection.
            return Box::pin(self.pinned_at(&spec).await?.explain_ast_internal(
                ast,
                cypher,
                params,
                replacement_scans,
            ))
            .await;
        }

        self.explain_ast_internal(ast, cypher, params, replacement_scans)
            .await
    }

    async fn explain_ast_internal(
        &self,
        ast: uni_cypher::ast::Query,
        cypher: &str,
        params: uni_common::Params,
        replacement_scans: bool,
    ) -> Result<ExplainOutput> {
        let env = Arc::new(self.planner_env(
            uni_query::ParamBinding::bound(params.clone()),
            replacement_scans,
        ));
        // Phase 5a-impl: `plan_statement` applies the fork-aware fusion
        // rewrite so explain output reflects the operators the executor will
        // actually pick on a forked session.
        let logical_plan = self.plan_statement(&env, ast, cypher)?;
        // Refuse what running the statement would refuse at planning (an
        // unknown function, an argument type a plugin never accepts): the
        // physical plan is built and dropped, nothing runs.
        //
        // EXPLAIN describes the plan for any parameter values, so a parameter
        // the caller did not supply is checked as NULL, and a refusal that
        // comes from such a parameter (its absence, or NULL where a value is
        // required) is not EXPLAIN's to raise; running the statement raises
        // it.
        let executor = self.statement_executor(self.config.clone(), &env);
        let inner = match &logical_plan {
            LogicalPlan::Explain { plan } => plan.as_ref(),
            other => other,
        };
        let missing: Vec<String> = uni_cypher::parse_with_parameters(cypher)
            .map(|(_, names)| names)
            .unwrap_or_default()
            .into_iter()
            .filter(|n| !params.contains_key(n))
            .collect();
        let mut check_params = params.clone();
        for name in &missing {
            check_params.insert(name.clone(), ApiValue::Null);
        }
        if let Err(e) = executor
            .check_plan(inner, &self.properties, &check_params)
            .await
        {
            let err = into_query_error(e, cypher);
            let from_missing = matches!(err, UniError::ParameterMissing { .. })
                || missing
                    .iter()
                    .any(|n| err.to_string().contains(&format!("${n}")));
            if !from_missing {
                return Err(err);
            }
        }
        env.planner()
            .explain_logical_plan(&logical_plan)
            .map_err(|e| into_query_error(e, cypher))
    }

    /// Profile a Cypher query execution.
    pub(crate) async fn profile_internal(
        &self,
        cypher: &str,
        params: uni_common::Params,
        cancel: CancelScope,
        overrides: QueryOverrides,
        replacement_scans: bool,
    ) -> Result<(QueryResult, ProfileOutput)> {
        run_statement(
            cypher,
            &params.clone(),
            overrides.limits(&self.config, &cancel),
            self.profile_internal_on_stack(cypher, params, cancel, overrides, replacement_scans),
        )
        .await
    }

    /// [`Self::profile_internal`], with the stack the statement needs.
    async fn profile_internal_on_stack(
        &self,
        cypher: &str,
        params: uni_common::Params,
        cancel: CancelScope,
        overrides: QueryOverrides,
        replacement_scans: bool,
    ) -> Result<(QueryResult, ProfileOutput)> {
        let ast = self.parse_checking_parameters(cypher, &params)?;
        let (ast, tt_spec) = split_time_travel(ast);

        if let Some(spec) = tt_spec {
            // `profile` executes, so pinning is mandatory rather than cosmetic:
            // profiling the live version would report timings for rows the
            // caller did not ask about.
            self.validate_time_travel(&ast, cypher)?;
            return Box::pin(self.pinned_at(&spec).await?.profile_ast_internal(
                ast,
                cypher,
                params,
                cancel,
                overrides,
                replacement_scans,
            ))
            .await;
        }

        self.profile_ast_internal(ast, cypher, params, cancel, overrides, replacement_scans)
            .await
    }

    async fn profile_ast_internal(
        &self,
        ast: uni_cypher::ast::Query,
        cypher: &str,
        params: uni_common::Params,
        cancel: CancelScope,
        overrides: QueryOverrides,
        replacement_scans: bool,
    ) -> Result<(QueryResult, ProfileOutput)> {
        let plan_start = Instant::now();
        // One environment for the plan and for PROFILE's embedded EXPLAIN: it
        // used to plan without the parameters (`LIMIT $k` failed) and explain
        // without the cardinality cache (#365).
        let env = Arc::new(self.planner_env(
            uni_query::ParamBinding::bound(params.clone()),
            replacement_scans,
        ));
        let logical_plan = self.plan_statement(&env, ast, cypher)?;
        let plan_time = plan_start.elapsed();

        let config = overrides.apply(&self.config);
        self.storage.refresh_read_cut().await;
        let mut executor = self.statement_executor(config.clone(), &env);
        cancel.begin_execution()?;
        cancel.install(&mut executor);

        let projection_order = extract_projection_order(&logical_plan);

        let (results, mut profile_output) =
            run_profile(&executor, logical_plan, &params, cypher, &cancel, &config).await?;

        let columns = columns_for_results(&results, projection_order)?;
        let rows = rows_for_results(results, &columns, true);

        // PROFILE used to return `Default::default()` here, i.e. a result whose
        // every metric read zero — the one query form a user runs *specifically*
        // to see metrics.
        profile_output.logical_planning_ms = plan_time.as_secs_f64() * 1000.0;
        let metrics = QueryMetrics {
            plan_time,
            rows_returned: rows.len(),
            ..Default::default()
        };
        let mut result = QueryResult::new(columns.names, rows, Vec::new(), metrics);
        result.set_counters(executor.take_counters());
        result.set_declined_reasons(executor.take_declined_reasons());
        Ok((result, profile_output))
    }

    pub(crate) async fn execute_cursor_internal_with_config(
        &self,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        cancel: CancelScope,
        replacement_scans: bool,
    ) -> Result<QueryCursor> {
        run_statement(
            cypher,
            &params.clone(),
            limits(config.query_timeout, config.max_query_memory, &cancel),
            self.execute_cursor_internal_with_config_on_stack(
                cypher,
                params,
                config,
                cancel,
                replacement_scans,
            ),
        )
        .await
    }

    /// [`Self::execute_cursor_internal_with_config`], with the stack the statement needs.
    async fn execute_cursor_internal_with_config_on_stack(
        &self,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        cancel: CancelScope,
        replacement_scans: bool,
    ) -> Result<QueryCursor> {
        let ast = self.parse_checking_parameters(cypher, &params)?;
        let (ast, tt_spec) = split_time_travel(ast);

        if let Some(spec) = tt_spec {
            // Streaming executes too, so the cursor must be built on the pinned
            // instance -- its storage is what the stream reads from.
            self.validate_time_travel(&ast, cypher)?;
            return Box::pin(self.pinned_at(&spec).await?.cursor_from_ast(
                ast,
                cypher,
                params,
                config,
                cancel,
                replacement_scans,
            ))
            .await;
        }

        self.cursor_from_ast(ast, cypher, params, config, cancel, replacement_scans)
            .await
    }

    async fn cursor_from_ast(
        &self,
        ast: uni_cypher::ast::Query,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        cancel: CancelScope,
        replacement_scans: bool,
    ) -> Result<QueryCursor> {
        let env = Arc::new(self.planner_env(
            uni_query::ParamBinding::bound(params.clone()),
            replacement_scans,
        ));
        let logical_plan = self.plan_statement(&env, ast, cypher)?;

        self.storage.refresh_read_cut().await;
        let mut executor = self.statement_executor(config.clone(), &env);
        cancel.begin_execution()?;
        cancel.install(&mut executor);

        Ok(self.build_guarded_cursor(executor, logical_plan, params, cypher, &config, cancel))
    }

    /// Assemble the streaming cursor shared by the session and transaction
    /// entry points.
    ///
    /// The two callers differ only in how they *prepare* — the session one
    /// takes a per-query config override, the transaction one rejects
    /// time-travel and installs the tx-private L0. From the configured executor
    /// onward the work is identical: batches to rows, re-chunk to `batch_size`,
    /// and guard the stream against the deadline, the memory ceiling and the
    /// cancellation token.
    ///
    /// That tail used to be copy-pasted into both functions, and the copies
    /// drifted: every limit added to the session cursor was absent from the
    /// transaction one, so a transaction cursor streamed unbounded while the
    /// builder happily accepted `.timeout()` and `.cancellation_token()`.
    /// Keeping one body is what stops that recurring.
    fn build_guarded_cursor(
        &self,
        executor: uni_query::Executor,
        logical_plan: LogicalPlan,
        params: uni_common::Params,
        cypher: &str,
        config: &UniConfig,
        cancel: CancelScope,
    ) -> QueryCursor {
        let projection_order = extract_projection_order(&logical_plan);
        let projection_order_for_rows = projection_order.clone();
        let cypher_for_error = cypher.to_string();
        let batch_size = config.batch_size;
        let max_mem = config.max_query_memory;

        // Mirrors `execute_plan_internal`, which enforces the deadline twice:
        // a `tokio::time::timeout` around execution (installed below) plus an
        // explicit post-execution comparison. The second one is load-bearing —
        // an in-memory query can finish the whole plan inside a single poll
        // without ever returning `Pending`, so the timer never gets a chance to
        // fire and only the elapsed-time comparison catches the overrun.
        let query_timeout = config.query_timeout;

        let stream = executor.execute_stream(logical_plan, self.properties.clone(), params);

        // Time spent inside the executor, accumulated across polls — not wall
        // clock from cursor creation.
        //
        // A cursor is lazy and `execute_stream` is now genuinely incremental
        // (#240), so the query runs interleaved with its consumer. An absolute
        // deadline would charge the consumer's own think-time to the query's
        // budget, and a caller paging a large result with any work between
        // batches would hit `query_timeout` — 30 s by default — through no
        // fault of the query. That is not what the timeout means on the
        // materializing path, and it must not become what it means here.
        //
        // Charging only the time spent awaiting the executor keeps the two
        // paths saying the same thing. Wall clock was exact before this became
        // a real stream only because every batch arrived in the first poll.
        let executed_micros = Arc::new(AtomicU64::new(0));

        // The caller's task-local context — principal and plugin registries —
        // is in scope only while the cursor is being built; the
        // stream executes later, polled by the consumer outside that scope. A
        // procedure reached on a later poll would then see no principal at its
        // capability gate and no session-scoped plugins. Capture both here and
        // re-install them around every poll of the executor.
        let plugins = uni_query::PluginContext::current();
        let stream = {
            let executed_micros = Arc::clone(&executed_micros);
            futures::stream::unfold(stream, move |mut inner| {
                let executed_micros = Arc::clone(&executed_micros);
                let plugins = plugins.clone();
                async move {
                    let started = Instant::now();
                    let item = plugins.scope(inner.next()).await;
                    let spent = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                    executed_micros.fetch_add(spent, Ordering::Relaxed);
                    item.map(|item| (item, inner))
                }
            })
        };
        let executed_for_rows = Arc::clone(&executed_micros);

        // Running total across batches, mirroring how the materializing path
        // measures the whole result set at once. Now that batches genuinely
        // arrive one at a time, this fires while the result is still growing
        // instead of reporting an allocation already paid for.
        let mut streamed_bytes: usize = 0;

        // The result's column names, fixed by the first batch that has rows.
        let mut named_columns: Option<ResultColumns> = None;

        // Convert raw hash-map batches to Row batches, chunked by batch_size.
        let row_stream = stream
            .map(move |batch_res| {
                let results = batch_res
                    .map_err(|e| into_stream_error(e, &cypher_for_error, query_timeout, max_mem))?;
                // Applied to the executor's own output, not to the re-chunked
                // pieces below, so a slow consumer paging an already-computed
                // result is not charged against the query's execution budget.
                if Duration::from_micros(executed_for_rows.load(Ordering::Relaxed)) > query_timeout
                {
                    return Err(query_timed_out_error(query_timeout));
                }
                if max_mem > 0 {
                    streamed_bytes = streamed_bytes.saturating_add(estimate_result_bytes(&results));
                    if streamed_bytes > max_mem {
                        return Err(memory_limit_error(streamed_bytes, max_mem));
                    }
                }
                if results.is_empty() {
                    return Ok(vec![]);
                }
                // Named once, from the first batch that has rows, and reused.
                //
                // With no projection order to go on, `columns_for_results`
                // derives the names from `results[0]` — and a row is a
                // `HashMap`, so its key set is whatever that batch happened to
                // hold. Deriving per batch would let two batches of one result
                // disagree about their own columns, and a `Row` carries the
                // column list it was built with. One item per query hid this;
                // a real stream does not.
                let columns = match &named_columns {
                    Some(columns) => columns.clone(),
                    None => {
                        let columns =
                            columns_for_results(&results, projection_order_for_rows.clone())?;
                        named_columns = Some(columns.clone());
                        columns
                    }
                };
                Ok(rows_for_results(results, &columns, false))
            })
            // Re-chunk into batch_size-sized pieces
            .flat_map(
                move |batch_res: std::result::Result<Vec<Row>, UniError>| match batch_res {
                    Ok(rows) if batch_size > 0 => {
                        let chunks: Vec<_> =
                            rows.chunks(batch_size).map(|c| Ok(c.to_vec())).collect();
                        futures::stream::iter(chunks).boxed()
                    }
                    other => futures::stream::iter(vec![other]).boxed(),
                },
            );

        // Wall-clock ceiling and cooperative cancellation.
        //
        // The materializing path gets both from `execute_plan_internal`, which
        // wraps execution in `tokio::time::timeout` and hands the token to the
        // executor. Neither reached the cursor, so `.timeout()`,
        // `.max_memory()` and `.cancellation_token()` were all accepted by the
        // builder and silently ignored once `.cursor()` was the terminal.
        //
        // `GraphContext::check_timeout` is not sufficient on its own: it fires
        // only where an operator happens to call it, and no scan/join/traverse
        // plan reaches one — which is why the executor token set above needs
        // this outer guard to have any observable effect.
        //
        // The ceiling is the query's *remaining execution budget*, not a wall
        // clock from cursor creation. The two were the same number while
        // `execute_stream` yielded a single batch — all the work happened in
        // the first poll and later polls resolved from a materialized vector.
        // Now that batches arrive as they are produced (#240) they are not, and
        // an absolute ceiling would fail a cursor for being read slowly.
        let guarded = futures::stream::unfold(Some(row_stream.boxed()), move |state| {
            let cancel = cancel.clone();
            let executed_micros = Arc::clone(&executed_micros);
            async move {
                let stream = state?;
                let next = stream.into_future();
                let remaining = query_timeout.saturating_sub(Duration::from_micros(
                    executed_micros.load(Ordering::Relaxed),
                ));
                // `biased` so an already-cancelled scope wins deterministically
                // rather than racing the first poll. An empty scope pends
                // forever, so the branch is safe to take unconditionally.
                let outcome = tokio::select! {
                    biased;
                    () = cancel.cancelled() => None,
                    res = tokio::time::timeout(remaining, next) => Some(res),
                };
                match outcome {
                    // Emit the failure once, then end the stream — re-polling a
                    // timed-out or cancelled cursor must not yield the same
                    // error forever.
                    None => Some((Err(query_cancelled_error()), None)),
                    Some(Err(_elapsed)) => Some((Err(query_timed_out_error(query_timeout)), None)),
                    Some(Ok((Some(item), rest))) => Some((item, Some(rest))),
                    Some(Ok((None, _exhausted))) => None,
                }
            }
        });

        // We need columns ahead of time for QueryCursor if possible.
        let columns = ResultColumns::new(projection_order.unwrap_or_default()).names;

        // `.fuse()` is required, not cosmetic: `stream::unfold` panics if polled
        // after it yields `None`, and callers legitimately do that — an empty
        // result set polls once, and `fetch_one()` on an exhausted cursor polls
        // again to confirm exhaustion. The previous `map`/`flat_map` chain
        // tolerated it, so dropping the fuse turns a supported call into a
        // panic that crosses the pyo3 boundary.
        let rows = guarded.fuse();
        match stack_for(cypher) {
            0 => QueryCursor::new(columns, Box::pin(rows)),
            bytes => QueryCursor::new(
                columns,
                Box::pin(uni_query::deep_stack::OnStack::new(rows, bytes)),
            ),
        }
    }

    pub(crate) async fn execute_internal(
        &self,
        cypher: &str,
        params: uni_common::Params,
    ) -> Result<QueryResult> {
        self.execute_internal_with_config(
            cypher,
            params,
            self.config.clone(),
            CancelScope::default(),
            false,
        )
        .await
    }

    /// Execute a Cypher query with a private transaction L0 buffer.
    /// The tx_l0 is installed on the executor so both reads and mutations
    /// are routed through the caller's private L0 (commit-time serialization).
    /// `overrides` replace `UniConfig::query_timeout` / `max_query_memory` for
    /// this statement alone, which is how the transaction builders' `.timeout()`
    /// and `.max_memory()` bind. When nothing is overridden the executor keeps
    /// the template's config, so the executor-template fast path — the reason
    /// this entry point exists — is untouched.
    #[expect(
        clippy::too_many_arguments,
        reason = "transaction read path already carries the full tx context"
    )]
    pub(crate) async fn execute_internal_with_tx_l0(
        &self,
        cypher: &str,
        params: uni_common::Params,
        tx_l0: std::sync::Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>,
        id_reservoir: Option<Arc<uni_store::runtime::TxIdReservoir>>,
        read_snapshot: Option<uni_store::runtime::SnapshotView>,
        cancel: CancelScope,
        overrides: QueryOverrides,
    ) -> Result<QueryResult> {
        run_statement(
            cypher,
            &params.clone(),
            overrides.limits(&self.config, &cancel),
            self.execute_internal_with_tx_l0_on_stack(
                cypher,
                params,
                tx_l0,
                id_reservoir,
                read_snapshot,
                cancel,
                overrides,
            ),
        )
        .await
    }

    /// [`Self::execute_internal_with_tx_l0`], with the stack the statement needs.
    #[expect(
        clippy::too_many_arguments,
        reason = "transaction read path already carries the full tx context"
    )]
    async fn execute_internal_with_tx_l0_on_stack(
        &self,
        cypher: &str,
        params: uni_common::Params,
        tx_l0: std::sync::Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>,
        id_reservoir: Option<Arc<uni_store::runtime::TxIdReservoir>>,
        read_snapshot: Option<uni_store::runtime::SnapshotView>,
        cancel: CancelScope,
        overrides: QueryOverrides,
    ) -> Result<QueryResult> {
        let total_start = Instant::now();
        let env = Arc::new(self.planner_env(uni_query::ParamBinding::bound(params.clone()), false));

        // Write-path plan cache: a hit skips parse + planning for a repeated
        // statement shape (the dominant ingest pattern, e.g. `UNWIND … CREATE`).
        // The cached value is the *pre-rewrite* logical plan — the rewrites and
        // parameter binding still run per execution below, so reuse is
        // independent of both live fork-index state and parameter values.
        let schema_version = self.schema.schema().schema_version;
        let text_key = crate::api::session::plan_cache_key(cypher);
        // The effective key folds in the values of any LIMIT/SKIP parameters the
        // planner baked into the cached plan, so a `LIMIT $n` read inside a tx is
        // never served another value's plan.
        let cached_plan = self.plan_cache.lock().ok().and_then(|mut cache| {
            let key = cache.effective_key(text_key, &params);
            cache
                .get(key, cypher, schema_version)
                .map(|e| (e.plan.clone(), Arc::clone(&e.parameters)))
        });

        let (logical_plan_raw, parse_time, plan_time, plan_cache_hit) =
            if let Some((plan, parameters)) = cached_plan {
                check_parameters(&parameters, |name| params.contains_key(name))?;
                (
                    plan,
                    std::time::Duration::ZERO,
                    std::time::Duration::ZERO,
                    true,
                )
            } else {
                let parse_start = Instant::now();
                let (ast, parameters) =
                    uni_cypher::parse_with_parameters(cypher).map_err(into_parse_error)?;
                let parse_time = parse_start.elapsed();
                self.check_statement_parameters(&ast, &parameters, &params, cypher)?;

                let (ast, tt_spec) = split_time_travel(ast);
                if tt_spec.is_some() {
                    return Err(UniError::Query {
                        message: "Time-travel queries are not supported within transactions"
                            .to_string(),
                        query: Some(cypher.to_string()),
                    });
                }

                let procedures = uni_query::called_procedures(&ast).into();
                let plan_start = Instant::now();
                let (lp, folded) = {
                    let planner = env.planner();
                    let lp = planner.plan(ast).map_err(|e| into_query_error(e, cypher))?;
                    let folded = planner.folded_limit_skip_params();
                    (lp, folded)
                };
                let plan_time = plan_start.elapsed();

                // Cache the pre-rewrite logical plan for subsequent batches,
                // under the effective key (folding in any LIMIT/SKIP parameter
                // values baked into this plan).
                let lp = Arc::new(lp);
                //
                // Not a deep plan: the cache drops an entry on whatever stack
                // the statement that evicts it has.
                if stack_for(cypher) == 0
                    && let Ok(mut cache) = self.plan_cache.lock()
                {
                    cache.note_folded_params(text_key, folded);
                    let key = cache.effective_key(text_key, &params);
                    cache.insert(
                        key,
                        crate::api::session::PlanCacheEntry {
                            plan: Arc::clone(&lp),
                            query: cypher.to_string(),
                            parameters: parameters.into(),
                            procedures,
                            schema_version,
                            hit_count: 0,
                        },
                    );
                }
                (lp, parse_time, plan_time, false)
            };

        // Rewrites run on every execution: cheap tree-walks that must reflect
        // live fork-index state, so they are intentionally not cached. The
        // owned plan is produced here, outside the plan-cache mutex.
        let logical_plan = env.finish(Arc::unwrap_or_clone(logical_plan_raw));

        self.storage.refresh_read_cut().await;
        // Overrides have to reach the executor's config before execution: the
        // DataFusion pool is built from `config.max_query_memory` at plan time,
        // and every operator's deadline from `config.query_timeout`, so setting
        // either afterwards would bound nothing.
        let mut executor = self.statement_executor(overrides.apply(&self.config), &env);
        let timeout_duration = overrides.timeout_or(&self.config);
        let max_mem = overrides.max_memory_or(&self.config);
        // The statement's scope on the transaction buffer: its writes pay the
        // write throttle once, and its side-effect counts see what it created.
        let _statement = uni_store::runtime::l0::StatementScope::begin(tx_l0.clone());
        executor.set_transaction_l0(tx_l0);
        executor.set_read_snapshot(read_snapshot);
        if let Some(r) = id_reservoir {
            executor.set_id_reservoir(r);
        }
        cancel.begin_execution()?;
        cancel.install(&mut executor);

        let projection_order = extract_projection_order(&logical_plan);

        let exec_start = Instant::now();
        // Measured from the start of the statement, parse and plan included:
        // the transaction builders used to enforce their `.timeout()` with a
        // `tokio::time::timeout` wrapped around this whole call, which bounded
        // planning too but could not loosen the database setting below it. The
        // deadline now lives here, once, at its effective value.
        let deadline = uni_common::deadline::deadline_after(total_start, timeout_duration);
        // The transaction's own scope reaches execution here. Without this the
        // token accepted by `TxQueryBuilder::cancellation_token` was discarded
        // for want of a parameter to put it in, and `Transaction::cancel()`
        // cancelled a token nothing was listening to.
        //
        // `query_timeout` is enforced here too, for the same reason the memory
        // ceiling below is: the session paths wrapped execution in
        // `tokio::time::timeout` and the transaction paths did not, so a
        // statement run inside a transaction had a cancellation scope but no
        // wall-clock bound whatsoever. An asymmetry between the two surfaces is
        // the shape of defect this work removes, not one to add to.
        let results = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(UniError::Cancelled),
            res = tokio::time::timeout(
                deadline.saturating_duration_since(exec_start),
                executor.execute(logical_plan, &self.properties, &params),
            ) => res
                .map_err(|_| query_timed_out_error(timeout_duration))?
                .map_err(|e| into_execution_error(e, cypher, timeout_duration, max_mem))?,
        };
        let exec_time = exec_start.elapsed();

        // A query that completes inside a single poll never lets the timer
        // fire, so the elapsed time is compared directly as well — the same
        // guard the session paths carry.
        if Instant::now() > deadline {
            return Err(query_timed_out_error(timeout_duration));
        }

        // `max_query_memory` was previously enforced only on the session's
        // materializing paths, so a transaction query had no ceiling at all.
        // Adding it to the cursor without adding it here would have handed the
        // transaction surface a fresh asymmetry — streaming stricter than
        // materializing — which is the shape of defect this work removes.
        enforce_memory_limit(&results, max_mem)?;

        let columns = columns_for_results(&results, projection_order)?;
        let rows = rows_for_results(results, &columns, true);

        let metrics = QueryMetrics {
            parse_time,
            plan_time,
            exec_time,
            total_time: total_start.elapsed(),
            rows_returned: rows.len(),
            plan_cache_hit,
            ..Default::default()
        };

        let mut result = QueryResult::new(columns.names, rows, executor.take_warnings(), metrics);
        result.set_counters(executor.take_counters());
        result.set_declined_reasons(executor.take_declined_reasons());
        Ok(result)
    }

    /// Profile a Cypher query within a transaction's private L0 buffer.
    ///
    /// Parallel to [`Self::execute_internal_with_tx_l0`] but invokes
    /// `Executor::profile`, returning per-operator timing/memory stats
    /// alongside the result rows. The tx_l0 is installed on the executor
    /// so mutations land in the caller's private L0 (commit-time
    /// serialization) — this is what lets `ExecuteBuilder::profile()`
    /// profile a transaction write end-to-end.
    #[expect(
        clippy::too_many_arguments,
        reason = "transaction profile path carries the same tx context as execute"
    )]
    pub(crate) async fn profile_internal_with_tx_l0(
        &self,
        cypher: &str,
        params: uni_common::Params,
        tx_l0: std::sync::Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>,
        id_reservoir: Option<Arc<uni_store::runtime::TxIdReservoir>>,
        read_snapshot: Option<uni_store::runtime::SnapshotView>,
        cancel: CancelScope,
        overrides: QueryOverrides,
    ) -> Result<(QueryResult, ProfileOutput)> {
        run_statement(
            cypher,
            &params.clone(),
            overrides.limits(&self.config, &cancel),
            self.profile_internal_with_tx_l0_on_stack(
                cypher,
                params,
                tx_l0,
                id_reservoir,
                read_snapshot,
                cancel,
                overrides,
            ),
        )
        .await
    }

    /// [`Self::profile_internal_with_tx_l0`], with the stack the statement needs.
    #[expect(
        clippy::too_many_arguments,
        reason = "transaction profile path carries the same tx context as execute"
    )]
    async fn profile_internal_with_tx_l0_on_stack(
        &self,
        cypher: &str,
        params: uni_common::Params,
        tx_l0: std::sync::Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>,
        id_reservoir: Option<Arc<uni_store::runtime::TxIdReservoir>>,
        read_snapshot: Option<uni_store::runtime::SnapshotView>,
        cancel: CancelScope,
        overrides: QueryOverrides,
    ) -> Result<(QueryResult, ProfileOutput)> {
        let ast = self.parse_checking_parameters(cypher, &params)?;

        let (ast, tt_spec) = split_time_travel(ast);

        if tt_spec.is_some() {
            return Err(UniError::Query {
                message: "Time-travel queries are not supported within transactions".to_string(),
                query: Some(cypher.to_string()),
            });
        }

        let plan_start = Instant::now();
        let env = Arc::new(self.planner_env(uni_query::ParamBinding::bound(params.clone()), false));
        let logical_plan = self.plan_statement(&env, ast, cypher)?;
        let plan_time = plan_start.elapsed();

        let config = overrides.apply(&self.config);
        self.storage.refresh_read_cut().await;
        let mut executor = self.statement_executor(config.clone(), &env);
        // The statement's scope on the transaction buffer: its writes pay the
        // write throttle once, and its side-effect counts see what it created.
        let _statement = uni_store::runtime::l0::StatementScope::begin(tx_l0.clone());
        executor.set_transaction_l0(tx_l0);
        executor.set_read_snapshot(read_snapshot);
        if let Some(r) = id_reservoir {
            executor.set_id_reservoir(r);
        }
        cancel.begin_execution()?;
        cancel.install(&mut executor);

        let projection_order = extract_projection_order(&logical_plan);

        let (results, mut profile_output) =
            run_profile(&executor, logical_plan, &params, cypher, &cancel, &config).await?;

        let columns = columns_for_results(&results, projection_order)?;
        let rows = rows_for_results(results, &columns, true);

        profile_output.logical_planning_ms = plan_time.as_secs_f64() * 1000.0;
        let metrics = QueryMetrics {
            plan_time,
            rows_returned: rows.len(),
            ..Default::default()
        };
        let mut result = QueryResult::new(columns.names, rows, executor.take_warnings(), metrics);
        result.set_counters(executor.take_counters());
        result.set_declined_reasons(executor.take_declined_reasons());
        Ok((result, profile_output))
    }

    /// Execute a cursor query with a private transaction L0 buffer.
    ///
    /// Mirrors `execute_cursor_internal_with_config` but installs the
    /// caller's private L0 so reads see uncommitted transaction writes, and the
    /// transaction's pinned read snapshot and id reservoir, exactly as
    /// [`Self::execute_internal_with_tx_l0`] does.
    ///
    /// The snapshot used to be missing here, so under `ssi_enabled` a cursor
    /// read the *live* L0 while `fetch_all` on the same transaction read the
    /// pinned one: a row another session committed after the transaction began
    /// was invisible to one terminal and visible to the other.
    #[expect(
        clippy::too_many_arguments,
        reason = "transaction cursor path carries the same tx context as execute"
    )]
    pub(crate) async fn execute_cursor_internal_with_tx_l0(
        &self,
        cypher: &str,
        params: uni_common::Params,
        tx_l0: std::sync::Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>,
        id_reservoir: Option<Arc<uni_store::runtime::TxIdReservoir>>,
        read_snapshot: Option<uni_store::runtime::SnapshotView>,
        config: UniConfig,
        cancel: CancelScope,
    ) -> Result<QueryCursor> {
        run_statement(
            cypher,
            &params.clone(),
            limits(config.query_timeout, config.max_query_memory, &cancel),
            self.execute_cursor_internal_with_tx_l0_on_stack(
                cypher,
                params,
                tx_l0,
                id_reservoir,
                read_snapshot,
                config,
                cancel,
            ),
        )
        .await
    }

    /// [`Self::execute_cursor_internal_with_tx_l0`], with the stack the statement needs.
    #[expect(
        clippy::too_many_arguments,
        reason = "transaction cursor path carries the same tx context as execute"
    )]
    async fn execute_cursor_internal_with_tx_l0_on_stack(
        &self,
        cypher: &str,
        params: uni_common::Params,
        tx_l0: std::sync::Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>,
        id_reservoir: Option<Arc<uni_store::runtime::TxIdReservoir>>,
        read_snapshot: Option<uni_store::runtime::SnapshotView>,
        config: UniConfig,
        cancel: CancelScope,
    ) -> Result<QueryCursor> {
        let ast = self.parse_checking_parameters(cypher, &params)?;

        let (ast, tt_spec) = split_time_travel(ast);

        if tt_spec.is_some() {
            return Err(UniError::Query {
                message: "Time-travel queries are not supported within transactions".to_string(),
                query: Some(cypher.to_string()),
            });
        }

        let env = Arc::new(self.planner_env(uni_query::ParamBinding::bound(params.clone()), false));
        let logical_plan = self.plan_statement(&env, ast, cypher)?;

        self.storage.refresh_read_cut().await;
        let mut executor = self.statement_executor(config.clone(), &env);
        executor.set_transaction_l0(tx_l0);
        executor.set_read_snapshot(read_snapshot);
        if let Some(r) = id_reservoir {
            executor.set_id_reservoir(r);
        }
        cancel.begin_execution()?;
        cancel.install(&mut executor);

        Ok(self.build_guarded_cursor(executor, logical_plan, params, cypher, &config, cancel))
    }

    pub(crate) async fn execute_internal_with_config(
        &self,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        cancel: CancelScope,
        replacement_scans: bool,
    ) -> Result<QueryResult> {
        run_statement(
            cypher,
            &params.clone(),
            limits(config.query_timeout, config.max_query_memory, &cancel),
            self.execute_internal_with_config_on_stack(
                cypher,
                params,
                config,
                cancel,
                replacement_scans,
            ),
        )
        .await
    }

    /// [`Self::execute_internal_with_config`], with the stack the statement needs.
    async fn execute_internal_with_config_on_stack(
        &self,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        cancel: CancelScope,
        replacement_scans: bool,
    ) -> Result<QueryResult> {
        let total_start = Instant::now();

        // Single parse: extract time-travel clause if present
        let parse_start = Instant::now();
        let ast = self.parse_checking_parameters(cypher, &params)?;
        let parse_time = parse_start.elapsed();

        let (ast, tt_spec) = split_time_travel(ast);

        if let Some(spec) = tt_spec {
            self.validate_time_travel(&ast, cypher)?;
            // Resolve to snapshot and execute on pinned instance
            let snapshot_id = self.resolve_time_travel(&spec).await?;
            let pinned = self.at_snapshot(&snapshot_id).await?;
            return pinned
                .execute_ast_internal(ast, cypher, params, config, cancel, replacement_scans)
                .await;
        }

        let mut result = self
            .execute_ast_internal(ast, cypher, params, config, cancel, replacement_scans)
            .await?;
        result.update_parse_timing(parse_time, total_start.elapsed());
        Ok(result)
    }

    /// Like `execute_internal_with_config` but also accepts a cancellation token.
    pub(crate) async fn execute_internal_with_config_and_token(
        &self,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        cancel: CancelScope,
        replacement_scans: bool,
    ) -> Result<QueryResult> {
        run_statement(
            cypher,
            &params.clone(),
            limits(config.query_timeout, config.max_query_memory, &cancel),
            self.execute_internal_with_config_and_token_on_stack(
                cypher,
                params,
                config,
                cancel,
                replacement_scans,
            ),
        )
        .await
    }

    /// [`Self::execute_internal_with_config_and_token`], with the stack the statement needs.
    async fn execute_internal_with_config_and_token_on_stack(
        &self,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        cancel: CancelScope,
        replacement_scans: bool,
    ) -> Result<QueryResult> {
        let total_start = Instant::now();

        let parse_start = Instant::now();
        let ast = self.parse_checking_parameters(cypher, &params)?;
        let parse_time = parse_start.elapsed();

        let (ast, tt_spec) = split_time_travel(ast);

        if let Some(spec) = tt_spec {
            self.validate_time_travel(&ast, cypher)?;
            let snapshot_id = self.resolve_time_travel(&spec).await?;
            let pinned = self.at_snapshot(&snapshot_id).await?;
            return pinned
                .execute_ast_internal(ast, cypher, params, config, cancel, replacement_scans)
                .await;
        }

        let env = Arc::new(self.planner_env(
            uni_query::ParamBinding::bound(params.clone()),
            replacement_scans,
        ));
        let logical_plan = env
            .planner()
            .plan(ast)
            .map_err(|e| into_query_error(e, cypher))?;

        let mut result = self
            .execute_plan_internal(logical_plan, &env, cypher, params, config, cancel)
            .await?;
        result.update_parse_timing(parse_time, total_start.elapsed());
        Ok(result)
    }

    /// Execute a pre-parsed Cypher AST with a private transaction L0 override.
    pub(crate) async fn execute_ast_internal_with_tx_l0(
        &self,
        ast: uni_query::CypherQuery,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        tx_l0: std::sync::Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>,
        cancel: CancelScope,
    ) -> Result<QueryResult> {
        run_statement(
            cypher,
            &params.clone(),
            limits(config.query_timeout, config.max_query_memory, &cancel),
            self.execute_ast_internal_with_tx_l0_on_stack(
                ast, cypher, params, config, tx_l0, cancel,
            ),
        )
        .await
    }

    /// [`Self::execute_ast_internal_with_tx_l0`], with the stack the statement needs.
    async fn execute_ast_internal_with_tx_l0_on_stack(
        &self,
        ast: uni_query::CypherQuery,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        tx_l0: std::sync::Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>,
        cancel: CancelScope,
    ) -> Result<QueryResult> {
        let total_start = Instant::now();

        let plan_start = Instant::now();
        let env = Arc::new(self.planner_env(uni_query::ParamBinding::bound(params.clone()), false));
        let logical_plan = self.plan_statement(&env, ast, cypher)?;
        let plan_time = plan_start.elapsed();

        self.storage.refresh_read_cut().await;
        let mut executor = self.statement_executor(config.clone(), &env);
        // The statement's scope on the transaction buffer: its writes pay the
        // write throttle once, and its side-effect counts see what it created.
        let _statement = uni_store::runtime::l0::StatementScope::begin(tx_l0.clone());
        executor.set_transaction_l0(tx_l0);
        cancel.begin_execution()?;
        cancel.install(&mut executor);

        let projection_order = extract_projection_order(&logical_plan);

        let exec_start = Instant::now();
        let timeout_duration = config.query_timeout;
        let deadline = uni_common::deadline::deadline_after(exec_start, timeout_duration);
        // Mirrors `execute_ast_internal`: the executor's own token only reaches
        // operators that happen to call `check_timeout`, so correctness comes
        // from racing the scope against execution here. This twin was the one
        // AST path that did neither, which is why `Transaction::cancel()` was
        // inert for `Transaction::apply` and tx-bound Locy.
        //
        // The wall-clock bound is here for the same reason as in
        // `execute_tx_query_internal`: without it a transaction statement was
        // cancellable but not time-bounded.
        let results = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(UniError::Cancelled),
            res = tokio::time::timeout(
                timeout_duration,
                executor.execute(logical_plan, &self.properties, &params),
            ) => res
                .map_err(|_| query_timed_out_error(timeout_duration))?
                .map_err(|e| into_execution_error(e, cypher, config.query_timeout, config.max_query_memory))?,
        };
        let exec_time = exec_start.elapsed();

        if Instant::now() > deadline {
            return Err(query_timed_out_error(timeout_duration));
        }

        let columns = columns_for_results(&results, projection_order)?;
        let rows = rows_for_results(results, &columns, true);

        let metrics = QueryMetrics {
            parse_time: std::time::Duration::ZERO,
            plan_time,
            exec_time,
            total_time: total_start.elapsed(),
            rows_returned: rows.len(),
            ..Default::default()
        };

        let mut result = QueryResult::new(columns.names, rows, executor.take_warnings(), metrics);
        result.set_counters(executor.take_counters());
        result.set_declined_reasons(executor.take_declined_reasons());
        Ok(result)
    }

    /// Execute a pre-parsed Cypher AST through the planner and executor.
    ///
    /// The `cypher` parameter is the original query string, used only for
    /// error messages.
    pub(crate) async fn execute_ast_internal(
        &self,
        ast: uni_query::CypherQuery,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        cancel: CancelScope,
        replacement_scans: bool,
    ) -> Result<QueryResult> {
        run_statement(
            cypher,
            &params.clone(),
            limits(config.query_timeout, config.max_query_memory, &cancel),
            self.execute_ast_internal_on_stack(
                ast,
                cypher,
                params,
                config,
                cancel,
                replacement_scans,
            ),
        )
        .await
    }

    /// [`Self::execute_ast_internal`], with the stack the statement needs.
    async fn execute_ast_internal_on_stack(
        &self,
        ast: uni_query::CypherQuery,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        cancel: CancelScope,
        replacement_scans: bool,
    ) -> Result<QueryResult> {
        let total_start = Instant::now();
        let deadline = uni_common::deadline::deadline_after(total_start, config.query_timeout);

        let plan_start = Instant::now();
        let env = Arc::new(self.planner_env(
            uni_query::ParamBinding::bound(params.clone()),
            replacement_scans,
        ));
        let logical_plan = self.plan_statement(&env, ast, cypher)?;
        let plan_time = plan_start.elapsed();

        self.storage.refresh_read_cut().await;
        let mut executor = self.statement_executor(config.clone(), &env);
        cancel.begin_execution()?;
        cancel.install(&mut executor);

        let projection_order = extract_projection_order(&logical_plan);

        let exec_start = Instant::now();
        let timeout_duration = config.query_timeout;
        // See `execute_plan_internal` for why the scope is raced here rather
        // than left to the executor's cooperative checks.
        let results = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(UniError::Cancelled),
            res = tokio::time::timeout(
                timeout_duration,
                executor.execute(logical_plan, &self.properties, &params),
            ) => res
                .map_err(|_| query_timed_out_error(timeout_duration))?
                .map_err(|e| into_execution_error(e, cypher, config.query_timeout, config.max_query_memory))?,
        };
        let exec_time = exec_start.elapsed();

        // Instant-based deadline check for sub-millisecond timeouts that
        // tokio::time::timeout cannot catch due to timer wheel resolution.
        if Instant::now() > deadline {
            return Err(query_timed_out_error(timeout_duration));
        }

        enforce_memory_limit(&results, config.max_query_memory)?;

        let columns = columns_for_results(&results, projection_order)?;
        let rows = rows_for_results(results, &columns, true);

        let metrics = QueryMetrics {
            parse_time: std::time::Duration::ZERO,
            plan_time,
            exec_time,
            total_time: total_start.elapsed(),
            rows_returned: rows.len(),
            ..Default::default()
        };

        let mut result = QueryResult::new(columns.names, rows, executor.take_warnings(), metrics);
        result.set_counters(executor.take_counters());
        result.set_declined_reasons(executor.take_declined_reasons());
        Ok(result)
    }

    /// Resolve a time-travel spec to a snapshot ID.
    async fn resolve_time_travel(&self, spec: &uni_query::TimeTravelSpec) -> Result<String> {
        match spec {
            uni_query::TimeTravelSpec::Version(id) => Ok(id.clone()),
            uni_query::TimeTravelSpec::Timestamp(ts_str) => {
                let ts = chrono::DateTime::parse_from_rfc3339(ts_str)
                    .map_err(|e| {
                        into_parse_error(format!("Invalid timestamp '{}': {}", ts_str, e))
                    })?
                    .with_timezone(&chrono::Utc);
                self.resolve_time_travel_timestamp(ts).await
            }
        }
    }

    /// Resolve a `chrono::DateTime<Utc>` to the snapshot ID of the closest
    /// snapshot at or before that timestamp.
    pub(crate) async fn resolve_time_travel_timestamp(
        &self,
        ts: chrono::DateTime<chrono::Utc>,
    ) -> Result<String> {
        let manifest = self
            .storage
            .snapshot_manager()
            .find_snapshot_at_time(ts)
            .await
            .map_err(UniError::Internal)?
            .ok_or_else(|| UniError::Query {
                message: format!("No snapshot found at or before {}", ts),
                query: None,
            })?;
        Ok(manifest.snapshot_id)
    }

    /// Execute a pre-built logical plan, skipping parse and plan phases.
    ///
    /// Used by the plan cache and prepared statements to re-execute
    /// previously planned queries. `plan` is the planner's output before the
    /// statement-level rewrites, which are applied here under `env` on every
    /// execution (fork-index fusion must reflect live fork state): the plan
    /// cache and prepared statements used to execute their plans without
    /// them.
    pub(crate) async fn execute_plan_internal(
        &self,
        plan: uni_query::LogicalPlan,
        env: &Arc<uni_query::PlannerEnv>,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        cancel: CancelScope,
    ) -> Result<QueryResult> {
        run_statement(
            cypher,
            &params.clone(),
            limits(config.query_timeout, config.max_query_memory, &cancel),
            self.execute_plan_internal_on_stack(plan, env, cypher, params, config, cancel),
        )
        .await
    }

    /// [`Self::execute_plan_internal`], with the stack the statement needs.
    async fn execute_plan_internal_on_stack(
        &self,
        plan: uni_query::LogicalPlan,
        env: &Arc<uni_query::PlannerEnv>,
        cypher: &str,
        params: uni_common::Params,
        config: UniConfig,
        cancel: CancelScope,
    ) -> Result<QueryResult> {
        let total_start = Instant::now();
        let plan = env.finish(plan);

        self.storage.refresh_read_cut().await;
        let mut executor = self.statement_executor(config.clone(), env);
        cancel.begin_execution()?;
        cancel.install(&mut executor);

        let projection_order = extract_projection_order(&plan);

        let exec_start = Instant::now();
        let deadline = uni_common::deadline::deadline_after(exec_start, config.query_timeout);
        let timeout_duration = config.query_timeout;
        // Race execution against the cancellation scope. Handing the token to
        // the executor is not sufficient on its own: it only reaches
        // `GraphContext::check_timeout`, which no scan/join/traverse plan
        // calls, so a cancelled statement previously ran to completion and
        // returned its rows. `biased` makes an already-cancelled scope win
        // deterministically instead of racing the first poll.
        let results = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(UniError::Cancelled),
            res = tokio::time::timeout(
                timeout_duration,
                executor.execute(plan, &self.properties, &params),
            ) => res
                .map_err(|_| query_timed_out_error(timeout_duration))?
                .map_err(|e| into_execution_error(e, cypher, config.query_timeout, config.max_query_memory))?,
        };
        let exec_time = exec_start.elapsed();

        if Instant::now() > deadline {
            return Err(query_timed_out_error(timeout_duration));
        }

        enforce_memory_limit(&results, config.max_query_memory)?;

        let columns = columns_for_results(&results, projection_order)?;
        let rows = rows_for_results(results, &columns, true);

        let metrics = QueryMetrics {
            parse_time: std::time::Duration::ZERO,
            plan_time: std::time::Duration::ZERO,
            exec_time,
            total_time: total_start.elapsed(),
            rows_returned: rows.len(),
            ..Default::default()
        };

        let mut result = QueryResult::new(columns.names, rows, executor.take_warnings(), metrics);
        result.set_counters(executor.take_counters());
        result.set_declined_reasons(executor.take_declined_reasons());
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(keys: &[&str]) -> HashMap<String, ApiValue> {
        keys.iter()
            .map(|k| ((*k).to_string(), ApiValue::Null))
            .collect()
    }

    /// The planner's order wins, and it wins *unsorted* — query order is the
    /// contract, not alphabetical order.
    #[test]
    fn a_known_projection_order_is_used_verbatim() {
        let results = vec![row(&["zeta", "alpha"])];
        let cols =
            columns_for_results(&results, Some(vec!["zeta".into(), "alpha".into()])).unwrap();
        assert_eq!(*cols.names, vec!["zeta".to_string(), "alpha".to_string()]);
    }

    /// DDL and admin plans have no projection and no internal columns. The
    /// measured shapes across the integration suite are all of this form
    /// (`success`, `registered`, `plan`, `labels`), so the fallback has to
    /// keep working for them.
    #[test]
    fn an_unknown_order_still_falls_back_for_plain_column_names() {
        let results = vec![row(&["success"])];
        let cols = columns_for_results(&results, None).unwrap();
        assert_eq!(*cols.names, vec!["success".to_string()]);
    }

    /// The guard. These are exactly the row keys a traversal produced under a
    /// `UNION`, where the fallback sorted `b._labels` into position 0 and the
    /// caller returned the label list in place of the node (#190).
    #[test]
    fn an_unknown_order_over_internal_columns_is_an_error_not_a_guess() {
        let results = vec![row(&["b._labels", "b._vid", "b.name", "n"])];
        let err = columns_for_results(&results, None)
            .expect_err("guessing here returns an internal column as if it were the answer");
        let msg = err.to_string();
        assert!(
            msg.contains("b._labels"),
            "error must name the column: {msg}"
        );
        assert!(
            msg.contains("please file an issue"),
            "the guard reports a planner bug, not user error: {msg}"
        );
    }

    /// A user property named with a dot-suffix that merely *resembles* an
    /// internal column must not trip the guard — `RETURN n.name` legitimately
    /// produces the column name `n.name`.
    #[test]
    fn a_dotted_user_column_does_not_trip_the_guard() {
        let results = vec![row(&["n.name", "n.type_of_thing"])];
        let cols = columns_for_results(&results, None).unwrap();
        assert_eq!(
            *cols.names,
            vec!["n.name".to_string(), "n.type_of_thing".to_string()]
        );
    }
}
