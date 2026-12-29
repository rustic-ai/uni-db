// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Shows each statement to the hooks, and counts it, exactly once.
//!
//! Every entry point that runs a statement for a caller, once a policy allowed
//! it, calls [`StatementObserver::start`], which runs the before hooks, and
//! ends the [`Observation`] it gets. However the statement ends (its result,
//! an error, its future or cursor dropped) the after hooks then run once.
//!
//! A statement a policy or a before hook refused does not start: it gets no
//! after hook and is not counted. What a statement runs in turn (a procedure's
//! body, a command of a Locy program) is part of it and not observed.

// Rust guideline compliant

use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures::StreamExt;
use uni_common::{Result, UniError, Value};
use uni_plugin::traits::hook::{
    ExecuteContext, ParseContext, QueryMetrics as HookMetrics, QueryType as HookQueryType,
    StatementOutcome,
};
use uni_query::{ExplainOutput, QueryCursor, QueryMetrics, QueryResult};

use crate::api::UniInner;
use crate::api::hooks::{HookContext, QueryType, SessionHook};
use crate::api::locy_result::{LocyExplainOutput, LocyProfileOutput, LocyResult};
use crate::api::session::SessionMetricsInner;
use crate::api::statement::SessionParams;

/// The language of a statement as the phased hooks name it.
pub(crate) fn hook_query_type(kind: QueryType) -> HookQueryType {
    match kind {
        QueryType::Cypher => HookQueryType::Cypher,
        QueryType::Locy => HookQueryType::Locy,
        QueryType::Execute => HookQueryType::Execute,
    }
}

/// What surrounds the statements of a session: the parameters they read as
/// `$session`, and the hooks and counters they report to.
#[derive(Clone)]
pub(crate) struct StatementObserver(Arc<Observer>);

struct Observer {
    registry: Arc<uni_plugin::PluginRegistry>,
    /// The hooks added to the session itself.
    hooks: Vec<Arc<dyn SessionHook>>,
    session_id: String,
    /// `None` for an evaluation no session owns.
    counters: Option<(Arc<UniInner>, Arc<SessionMetricsInner>)>,
    /// Empty for an evaluation no session owns.
    params: SessionParams,
}

impl std::fmt::Debug for StatementObserver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementObserver")
            .field("session_id", &self.0.session_id)
            .field("session_hooks", &self.0.hooks.len())
            .finish_non_exhaustive()
    }
}

impl StatementObserver {
    /// The observer of the statements of a session or of its transactions.
    pub(crate) fn new(
        db: Arc<UniInner>,
        hooks: Vec<Arc<dyn SessionHook>>,
        session_id: String,
        metrics: Arc<SessionMetricsInner>,
        params: SessionParams,
    ) -> Self {
        Self(Arc::new(Observer {
            registry: Arc::clone(&db.plugin_registry),
            hooks,
            session_id,
            counters: Some((db, metrics)),
            params,
        }))
    }

    /// The observer of an evaluation no session owns: the registered hooks.
    pub(crate) fn without_session(registry: Arc<uni_plugin::PluginRegistry>) -> Self {
        Self(Arc::new(Observer {
            registry,
            hooks: Vec::new(),
            session_id: String::new(),
            counters: None,
            params: SessionParams::default(),
        }))
    }

    /// The parameters of a statement starting now, for which the caller bound
    /// `own`: these and the session's; see [`SessionParams::bind`].
    ///
    /// # Errors
    ///
    /// As [`SessionParams::bind`].
    pub(crate) fn bind_params(
        &self,
        own: HashMap<String, Value>,
    ) -> Result<HashMap<String, Value>> {
        self.0.params.bind(own)
    }

    /// Runs the before hooks of a statement that a policy has allowed.
    ///
    /// # Errors
    ///
    /// The refusal of a hook, and `UniError::InvalidArgument` for a parameter
    /// nested too deeply: a hook walks the parameters.
    pub(crate) fn start(
        &self,
        text: &str,
        kind: QueryType,
        params: &HashMap<String, Value>,
    ) -> Result<Observation> {
        uni_common::params::check_param_depth(params)?;
        let Observer {
            registry,
            hooks,
            session_id,
            counters: _,
            params: _,
        } = &*self.0;
        let registered = registry.hooks();
        // Text and parameters are copied for a hook only.
        let context = (!hooks.is_empty() || !registered.is_empty()).then(|| HookContext {
            session_id: session_id.clone(),
            query_text: text.to_owned(),
            query_type: kind,
            params: if hooks.is_empty() {
                HashMap::new()
            } else {
                params.clone()
            },
        });
        if let Some(context) = &context {
            for hook in hooks {
                hook.before_query(context)?;
            }
        }
        if !registered.is_empty() {
            // Encoding a large parameter costs, so only for a hook that reads it.
            let shown: Vec<(smol_str::SmolStr, datafusion::scalar::ScalarValue)> =
                if registered.iter().any(|hook| hook.reads_params()) {
                    params
                        .iter()
                        .map(|(name, value)| {
                            (
                                smol_str::SmolStr::new(name),
                                uni_plugin::convert::dynamic_scalar(value),
                            )
                        })
                        .collect()
                } else {
                    Vec::new()
                };
            let parsed = ParseContext::new(text, session_id)
                .with_query_type(hook_query_type(kind))
                .with_params(&shown);
            for hook in registered.iter() {
                if let uni_plugin::errors::HookOutcome::Reject { reason } = hook.on_parse(&parsed) {
                    return Err(UniError::HookRejected { message: reason });
                }
            }
        }
        Ok(Observation {
            observer: self.clone(),
            kind,
            context,
            started: Instant::now(),
            streamed: None,
            rows: 0,
            open: true,
        })
    }

    /// Reports a statement that failed before it could start with `error`.
    ///
    /// Returns the error to give the caller: a hook's refusal, or `error`.
    pub(crate) fn failed(
        &self,
        text: &str,
        kind: QueryType,
        params: &HashMap<String, Value>,
        error: UniError,
    ) -> UniError {
        match self.start(text, kind, params) {
            Ok(observation) => observation.fail(error),
            Err(refused) => refused,
        }
    }
}

/// A statement's result, as far as hooks and counters read it.
pub(crate) trait Observed {
    /// The metrics of the statement; `None` when its result carries none.
    fn observed_metrics(&self) -> Option<&QueryMetrics>;
}

impl Observed for QueryResult {
    fn observed_metrics(&self) -> Option<&QueryMetrics> {
        Some(self.metrics())
    }
}

impl Observed for LocyResult {
    fn observed_metrics(&self) -> Option<&QueryMetrics> {
        Some(self.metrics())
    }
}

impl<T: Observed> Observed for (T, uni_query::ProfileOutput) {
    fn observed_metrics(&self) -> Option<&QueryMetrics> {
        self.0.observed_metrics()
    }
}

impl Observed for (LocyResult, LocyProfileOutput) {
    fn observed_metrics(&self) -> Option<&QueryMetrics> {
        self.0.observed_metrics()
    }
}

impl Observed for ExplainOutput {
    fn observed_metrics(&self) -> Option<&QueryMetrics> {
        None
    }
}

impl Observed for LocyExplainOutput {
    fn observed_metrics(&self) -> Option<&QueryMetrics> {
        None
    }
}

impl Observed for crate::api::transaction::ApplyResult {
    fn observed_metrics(&self) -> Option<&QueryMetrics> {
        None
    }
}

/// A started statement, whose end the hooks and counters still have to see.
///
/// Dropping it reports the statement as cancelled: its future was dropped.
#[must_use = "a dropped observation reports its statement as cancelled"]
pub(crate) struct Observation {
    observer: StatementObserver,
    kind: QueryType,
    /// What the after hooks are shown; `None` without hooks.
    context: Option<HookContext>,
    started: Instant,
    /// Time a cursor took to open and to produce its batches, without the
    /// time its consumer took between them.
    streamed: Option<Duration>,
    /// Rows a cursor has returned.
    rows: usize,
    /// Whether the end is still to be reported.
    open: bool,
}

impl Observation {
    /// Reports how the statement ended, and returns `result`.
    pub(crate) fn finish<T: Observed>(mut self, result: Result<T>) -> Result<T> {
        match &result {
            Ok(value) => self.report(StatementOutcome::Completed, value.observed_metrics()),
            Err(e) => self.report(outcome_of(e), None),
        }
        result
    }

    /// Reports that the statement failed with `error`, and returns it.
    pub(crate) fn fail(mut self, error: UniError) -> UniError {
        self.report(outcome_of(&error), None);
        error
    }

    /// `cursor`, whose statement ends when it is exhausted, fails or is
    /// dropped.
    pub(crate) fn watch(mut self, cursor: QueryCursor) -> QueryCursor {
        self.streamed = Some(self.started.elapsed());
        let columns = Arc::new(cursor.columns().to_vec());
        let rows =
            futures::stream::unfold((cursor, self), |(mut cursor, mut observation)| async move {
                let polled = Instant::now();
                let batch = cursor.next_batch().await;
                if let Some(spent) = &mut observation.streamed {
                    *spent += polled.elapsed();
                }
                match &batch {
                    Some(Ok(rows)) => observation.rows += rows.len(),
                    Some(Err(e)) => observation.report(outcome_of(e), None),
                    None => observation.report(StatementOutcome::Completed, None),
                }
                batch.map(|batch| (batch, (cursor, observation)))
            });
        // A caller may ask an exhausted cursor again.
        QueryCursor::new(columns, Box::pin(rows.fuse()))
    }

    /// Counts the statement and runs its after hooks, the first time only.
    fn report(&mut self, outcome: StatementOutcome, metrics: Option<&QueryMetrics>) {
        if !std::mem::replace(&mut self.open, false) {
            return;
        }
        let elapsed = self.streamed.unwrap_or_else(|| self.started.elapsed());
        let observer = &*self.observer.0;
        let rows = metrics.map_or(self.rows, |m| m.rows_returned);
        if let Some((db, session)) = &observer.counters {
            if self.kind == QueryType::Locy {
                session.locy_evaluations.fetch_add(1, Ordering::Relaxed);
            } else {
                session.queries_executed.fetch_add(1, Ordering::Relaxed);
                db.total_queries.fetch_add(1, Ordering::Relaxed);
                session.total_query_time_us.fetch_add(
                    u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX),
                    Ordering::Relaxed,
                );
            }
            session
                .total_rows_returned
                .fetch_add(rows as u64, Ordering::Relaxed);
            session.total_rows_scanned.fetch_add(
                metrics.map_or(0, |m| m.rows_scanned) as u64,
                Ordering::Relaxed,
            );
        }

        let Some(context) = &self.context else {
            return;
        };
        let known;
        let metrics = match metrics {
            Some(metrics) => metrics,
            None => {
                known = QueryMetrics {
                    total_time: elapsed,
                    rows_returned: rows,
                    ..QueryMetrics::default()
                };
                &known
            }
        };
        for hook in &observer.hooks {
            contained("after_query", || {
                hook.after_query_outcome(context, metrics, outcome);
            });
        }
        let ended = ExecuteContext::new(&context.session_id)
            .with_statement(&context.query_text, hook_query_type(self.kind))
            .with_outcome(outcome);
        let shown = HookMetrics {
            elapsed: metrics.total_time,
            rows_out: metrics.rows_returned as u64,
            bytes_read: metrics.bytes_read as u64,
        };
        for hook in observer.registry.hooks().iter() {
            contained("on_execute_end", || hook.on_execute_end(&ended, &shown));
        }
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        self.report(StatementOutcome::Cancelled, None);
    }
}

/// The observation of a Locy program, which starts inside its evaluation.
///
/// A policy judges what the compiled program does, so the engine calls
/// [`Self::begin`] with the verdict; the caller ends it with
/// [`Self::finish`].
pub(crate) struct ProgramObservation {
    observer: StatementObserver,
    state: parking_lot::Mutex<ProgramState>,
}

enum ProgramState {
    /// Not compiled yet, or it does not compile.
    Unjudged,
    /// Refused by a policy or a before hook.
    Refused,
    Running(Observation),
}

impl ProgramObservation {
    pub(crate) fn new(observer: StatementObserver) -> Self {
        Self {
            observer,
            state: parking_lot::Mutex::new(ProgramState::Unjudged),
        }
    }

    /// Runs the before hooks of `program` if the policies `allowed` it.
    ///
    /// # Errors
    ///
    /// The refusal of a policy or a hook.
    pub(crate) fn begin(
        &self,
        program: &str,
        params: &HashMap<String, Value>,
        allowed: Result<()>,
    ) -> Result<()> {
        *self.state.lock() = ProgramState::Refused;
        allowed?;
        let observation = self.observer.start(program, QueryType::Locy, params)?;
        *self.state.lock() = ProgramState::Running(observation);
        Ok(())
    }

    /// Reports how the program ended, and returns `result`.
    pub(crate) fn finish<T: Observed>(
        self,
        program: &str,
        params: &HashMap<String, Value>,
        result: Result<T>,
    ) -> Result<T> {
        match self.state.into_inner() {
            ProgramState::Running(observation) => observation.finish(result),
            ProgramState::Refused => result,
            // It does not compile: the hooks see a statement that failed.
            ProgramState::Unjudged => {
                result.map_err(|e| self.observer.failed(program, QueryType::Locy, params, e))
            }
        }
    }
}

fn outcome_of(error: &UniError) -> StatementOutcome {
    match error {
        UniError::Cancelled => StatementOutcome::Cancelled,
        _ => StatementOutcome::Failed,
    }
}

/// Runs an after hook, whose panic must not fail a statement that has ended.
fn contained(phase: &str, hook: impl FnOnce()) {
    if let Err(e) = catch_unwind(AssertUnwindSafe(hook)) {
        tracing::error!("{phase} hook panicked: {e:?}");
    }
}
