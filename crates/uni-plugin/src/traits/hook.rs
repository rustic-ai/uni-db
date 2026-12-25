//! Session-lifecycle hooks — Postgres-style phased.
//!
//! The trait expands the legacy `before_query` / `after_query` shape to
//! phased hooks at parse / execute_start / execute_end / before_commit /
//! after_commit / abort (`on_analyze` and `on_plan` are deprecated and never
//! called). Each phase has a default no-op
//! implementation so existing hooks that only override the legacy methods
//! continue to work.

use std::time::Duration;

use datafusion::scalar::ScalarValue;
use smol_str::SmolStr;

use crate::errors::HookOutcome;

/// Classification of the query under observation.
///
/// Mirrors the host's surface-level distinction between Cypher reads,
/// Locy program evaluations, and Execute (mutation) statements without
/// pulling a `uni-db` dependency into `uni-plugin` (which would create a
/// circular dep). The bridge in `uni-db` is responsible for translating
/// between this enum and the host's `crate::api::hooks::QueryType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum QueryType {
    /// A Cypher query (read or write).
    #[default]
    Cypher,
    /// A Locy program evaluation.
    Locy,
    /// An execute (mutation) statement.
    Execute,
}

/// Slim mirror of the host's commit metadata.
///
/// Surfaced to phased `after_commit` hooks via `CommitContext` so they
/// observe real post-commit values instead of zero-filled stubs. The
/// fields are a deliberate subset — anything operationally meaningful
/// to a hook (commit count, version, WAL LSN, wall-clock duration).
///
/// The host's bridge populates this from its own `CommitResult`; this
/// type stays free of host imports to preserve `uni-plugin`'s
/// loader-agnostic invariant.
#[derive(Debug, Clone, Default)]
pub struct PluginCommitResult {
    /// Number of mutations committed.
    pub mutations: u64,
    /// Database version after commit.
    pub version: u64,
    /// WAL log sequence number of the commit (0 when no WAL is configured).
    pub wal_lsn: u64,
    /// Duration of the commit operation (lock + WAL + merge).
    pub duration: Duration,
}

/// Session-lifecycle hook plugin.
///
/// Every method has a default that does nothing; implementations override
/// only the phases they need. Phased dispatch lets a hook plugin perform
/// audit at `on_execute_end` without paying parse-time cost, etc.
pub trait SessionHook: Send + Sync {
    /// Called once for every statement a policy allowed, before anything of
    /// it runs, on every entry point: queries, writes, cursors, `EXPLAIN`,
    /// `PROFILE`, prepared statements, Locy programs and
    /// `Transaction::apply` (as `<locy-apply>`), in a transaction or not.
    ///
    /// Returning [`HookOutcome::Reject`] refuses the statement; the caller gets
    /// `UniError::HookRejected`, and in a transaction a refused Cypher
    /// statement makes it rollback-only, as any failed one does.
    fn on_parse(&self, _ctx: &ParseContext<'_>) -> HookOutcome {
        HookOutcome::Continue
    }

    /// Whether [`Self::on_parse`] reads [`ParseContext::params`].
    ///
    /// The parameters are converted for a statement only if one of its hooks
    /// reads them. A hook that returns `false` can be shown none.
    fn reads_params(&self) -> bool {
        true
    }

    /// Never called.
    ///
    /// Deprecated: the engine has no analysis phase this hook could run in,
    /// and [`AnalyzeContext`] carries only the session id, so a hook could
    /// neither inspect nor change anything. Use [`Self::on_parse`] (the
    /// query text) or [`Self::on_execute_start`] (after planning) instead.
    #[deprecated(
        since = "7.0.0",
        note = "never called: AnalyzeContext carries only the session id; use on_parse or on_execute_start; removed in 8.0.0"
    )]
    fn on_analyze(&self, _ctx: &AnalyzeContext<'_>) -> HookOutcome {
        HookOutcome::Continue
    }

    /// Never called.
    ///
    /// Deprecated: [`PlanContext`] carries only the session id, so a hook
    /// cannot see or rewrite the plan. Use [`Self::on_execute_start`], which
    /// runs once the statement is planned, or a physical optimizer rule
    /// (`PluginRegistrar::optimizer_rule`) to rewrite plans.
    #[deprecated(
        since = "7.0.0",
        note = "never called: PlanContext carries no plan; use on_execute_start or a physical optimizer rule; removed in 8.0.0"
    )]
    fn on_plan(&self, _ctx: &PlanContext<'_>) -> HookOutcome {
        HookOutcome::Continue
    }

    /// Called once per statement, after it is parsed and planned and
    /// immediately before it starts executing.
    ///
    /// Runs for every Cypher statement a session or transaction executes
    /// (including plan-cache hits, cursors, `PROFILE` and prepared
    /// statements) and once per Locy program; not for `EXPLAIN`, which does
    /// not execute, nor for a statement that fails to parse or plan.
    /// Returning [`HookOutcome::Reject`] stops the statement before it
    /// reads or writes anything; the caller gets `UniError::HookRejected`.
    fn on_execute_start(&self, _ctx: &ExecuteContext<'_>) -> HookOutcome {
        HookOutcome::Continue
    }

    /// Called once for every statement [`Self::on_parse`] let through, when
    /// it ends.
    ///
    /// Runs for a statement that failed or was cancelled too, `EXPLAIN`
    /// included: [`ExecuteContext::outcome`] tells them apart. A cursor ends
    /// when it is exhausted, fails or is dropped. `metrics` of a statement that
    /// did not complete hold its duration and the rows a cursor had returned.
    fn on_execute_end(&self, _ctx: &ExecuteContext<'_>, _metrics: &QueryMetrics) {}

    /// Called before commit; may reject the transaction.
    fn before_commit(&self, _ctx: &CommitContext<'_>) -> HookOutcome {
        HookOutcome::Continue
    }

    /// Called after a successful commit.
    fn after_commit(&self, _ctx: &CommitContext<'_>) {}

    /// Called once when a transaction ends without committing.
    ///
    /// `ctx.reason` is `"rollback"` for an explicit `rollback()`,
    /// `"dropped without commit"` when an uncommitted transaction is
    /// dropped, and `"commit failed: <error>"` when `commit()` fails. A
    /// panic here is contained and logged.
    fn on_abort(&self, _ctx: &AbortContext<'_>) {}
}

/// Parse-phase context.
///
/// `query_type` defaults to [`QueryType::Cypher`] for back-compat with
/// hooks built against the v1.0 shape; populate via
/// [`Self::with_query_type`] when the host knows the language up front.
/// `params` defaults to an empty slice; populate via
/// [`Self::with_params`] to surface bound query parameters to hooks
/// (Arrow-shaped to keep `uni-plugin` free of any `uni-common` dep).
#[derive(Debug)]
#[non_exhaustive]
pub struct ParseContext<'a> {
    /// Raw source text of the query.
    pub source: &'a str,
    /// Session identifier.
    pub session_id: &'a str,
    /// Query language classification (v1.1).
    pub query_type: QueryType,
    /// Bound query parameters as `(name, value)` pairs (v1.1).
    pub params: &'a [(SmolStr, ScalarValue)],
}

impl<'a> ParseContext<'a> {
    /// Construct a parse context with defaults for the v1.1 fields.
    ///
    /// Hooks built outside of `uni-plugin` use this constructor; the
    /// struct is `#[non_exhaustive]` so direct struct-literal
    /// construction is forbidden. `query_type` defaults to
    /// [`QueryType::Cypher`]; `params` defaults to an empty slice.
    /// Override via the builders below.
    #[must_use]
    pub fn new(source: &'a str, session_id: &'a str) -> Self {
        Self {
            source,
            session_id,
            query_type: QueryType::default(),
            params: &[],
        }
    }

    /// Override the query-language classification.
    #[must_use]
    pub fn with_query_type(mut self, query_type: QueryType) -> Self {
        self.query_type = query_type;
        self
    }

    /// Attach a borrowed slice of bound query parameters.
    #[must_use]
    pub fn with_params(mut self, params: &'a [(SmolStr, ScalarValue)]) -> Self {
        self.params = params;
        self
    }
}

/// Analyze-phase context.
#[derive(Debug)]
#[non_exhaustive]
pub struct AnalyzeContext<'a> {
    /// Session identifier.
    pub session_id: &'a str,
    /// Lifetime marker.
    pub _marker: std::marker::PhantomData<&'a ()>,
}

impl<'a> AnalyzeContext<'a> {
    /// Construct an analyze context.
    #[must_use]
    pub fn new(session_id: &'a str) -> Self {
        Self {
            session_id,
            _marker: std::marker::PhantomData,
        }
    }
}

/// Plan-phase context — placeholder for the actual logical-plan handle.
#[derive(Debug)]
#[non_exhaustive]
pub struct PlanContext<'a> {
    /// Session identifier.
    pub session_id: &'a str,
    /// Lifetime marker.
    pub _marker: std::marker::PhantomData<&'a ()>,
}

impl<'a> PlanContext<'a> {
    /// Construct a plan context.
    #[must_use]
    pub fn new(session_id: &'a str) -> Self {
        Self {
            session_id,
            _marker: std::marker::PhantomData,
        }
    }
}

/// How a statement ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum StatementOutcome {
    /// It returned its result; a cursor was read to its end.
    Completed,
    /// It returned an error.
    Failed,
    /// It was cancelled, or its future or cursor was dropped before the end.
    Cancelled,
}

/// Execute-phase context.
#[derive(Debug)]
#[non_exhaustive]
pub struct ExecuteContext<'a> {
    /// Session identifier.
    pub session_id: &'a str,
    /// Source text of the statement; empty when the host gave none.
    pub source: &'a str,
    /// Query language classification.
    pub query_type: QueryType,
    /// How the statement ended; `None` before its end.
    pub outcome: Option<StatementOutcome>,
    /// Lifetime marker.
    pub _marker: std::marker::PhantomData<&'a ()>,
}

impl<'a> ExecuteContext<'a> {
    /// Construct an execute context without a statement text or outcome.
    #[must_use]
    pub fn new(session_id: &'a str) -> Self {
        Self {
            session_id,
            source: "",
            query_type: QueryType::default(),
            outcome: None,
            _marker: std::marker::PhantomData,
        }
    }

    /// Name the statement.
    #[must_use]
    pub fn with_statement(mut self, source: &'a str, query_type: QueryType) -> Self {
        self.source = source;
        self.query_type = query_type;
        self
    }

    /// Say how the statement ended.
    #[must_use]
    pub fn with_outcome(mut self, outcome: StatementOutcome) -> Self {
        self.outcome = Some(outcome);
        self
    }
}

/// Commit-phase context.
///
/// `before_commit` callers leave `commit_result` as `None` (no result
/// exists yet). `after_commit` callers should populate it via
/// [`Self::with_commit_result`] so hooks observe real post-commit
/// metadata rather than zero-filled stubs (v1.1).
#[derive(Debug)]
#[non_exhaustive]
pub struct CommitContext<'a> {
    /// Session identifier.
    pub session_id: &'a str,
    /// Post-commit metadata (v1.1). `None` in `before_commit`; `Some`
    /// in `after_commit` when the host bridges the real result through.
    pub commit_result: Option<&'a PluginCommitResult>,
}

impl<'a> CommitContext<'a> {
    /// Construct a commit context with `commit_result = None`.
    #[must_use]
    pub fn new(session_id: &'a str) -> Self {
        Self {
            session_id,
            commit_result: None,
        }
    }

    /// Attach a borrowed post-commit result; used by `after_commit`.
    #[must_use]
    pub fn with_commit_result(mut self, result: &'a PluginCommitResult) -> Self {
        self.commit_result = Some(result);
        self
    }
}

/// Abort-phase context.
#[derive(Debug)]
#[non_exhaustive]
pub struct AbortContext<'a> {
    /// Session identifier.
    pub session_id: &'a str,
    /// Reason text.
    pub reason: &'a str,
}

impl<'a> AbortContext<'a> {
    /// Construct an abort context.
    #[must_use]
    pub fn new(session_id: &'a str, reason: &'a str) -> Self {
        Self { session_id, reason }
    }
}

/// Query execution metrics surfaced to `on_execute_end`.
#[derive(Clone, Debug, Default)]
pub struct QueryMetrics {
    /// Wall-clock duration of the entire query.
    pub elapsed: Duration,
    /// Rows produced (sum across output operators).
    pub rows_out: u64,
    /// Approximate bytes read from storage.
    pub bytes_read: u64,
}
