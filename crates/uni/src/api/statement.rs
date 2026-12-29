// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The one way a Cypher statement is planned and run.
//!
//! An entry point describes the statement as a [`StatementRun`] and calls one
//! of the terminals of [`UniInner`]: [`UniInner::run_text`] for rows,
//! [`UniInner::profile_text`], [`UniInner::cursor_text`],
//! [`UniInner::explain_text`], and [`UniInner::run_ast`] and
//! [`UniInner::run_plan`] for a statement already parsed or planned. They
//! differ in what they return only. Shared by all of them:
//!
//! - `in_one_state`: the state of the store the statement reads, which a
//!   snapshot restore may replace while it runs
//!   ([`uni_store::storage::store_state`]);
//! - `front_end`: parsing, the read-only and parameter checks, time travel,
//!   the plan cache and planning;
//! - `begin`: the executor with the statement's limits, the transaction it
//!   reads and writes through, its cancellation and its `on_execute_start`
//!   hooks;
//! - `bounded`: the deadline and cancellation of the execution;
//! - `result`: columns, rows, warnings and metrics.
//!
//! An option therefore works at every entry point or at none. What a session
//! or transaction does around a statement stays with it: authorization, then
//! the hooks ([`crate::api::statement_hooks`]), then the row locks, inside the
//! gate of the transaction ([`crate::api::tx_gate`]). Its parameters come from
//! [`SessionParams::bind`] before any of them: hooks, locks and the statement
//! see the same.

// Rust guideline compliant

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use uni_common::core::name_claims::FreeNames;
use uni_common::{Params, Result, UniConfig, UniError, Value};
use uni_cypher::ast::Query;
use uni_query::{
    ExplainOutput, LogicalPlan, ParamBinding, PlannerEnv, ProfileOutput, QueryCursor, QueryMetrics,
    QueryResult,
};
use uni_store::runtime::l0::{L0Buffer, StatementScope};
use uni_store::runtime::{SnapshotView, TxIdReservoir};
use uni_store::storage::store_state::SeenState;

use crate::api::impl_query::{
    CancelScope, QueryOverrides, check_parameters, columns_for_results, enforce_memory_limit,
    extract_projection_order, into_execution_error, into_parse_error, into_query_error,
    query_timed_out_error, rows_for_results, split_time_travel,
};
use crate::api::session::{PlanCache, PlanCacheEntry, PlanCacheMetrics, plan_cache_key};
use crate::api::statement_stack::{run_statement, stack_for};
use crate::api::{PlanVersion, UniInner};

/// What a statement of a transaction reads and writes through.
#[derive(Clone)]
pub(crate) struct TxView {
    /// The private buffer: the transaction's, or a Locy evaluation's overlay.
    pub(crate) l0: Arc<parking_lot::RwLock<L0Buffer>>,
    /// The transaction's reserved ids; `None` for an overlay without a
    /// transaction, whose ids come from the writer.
    pub(crate) id_reservoir: Option<Arc<TxIdReservoir>>,
    /// The pinned snapshot; `None` for live reads (SSI off).
    pub(crate) snapshot: Option<SnapshotView>,
}

impl TxView {
    /// Routes everything `executor` reads and writes through this view.
    pub(crate) fn install(&self, executor: &mut uni_query::Executor) {
        let Self {
            l0,
            id_reservoir,
            snapshot,
        } = self;
        executor.set_transaction_l0(Arc::clone(l0));
        executor.set_read_snapshot(snapshot.clone());
        if let Some(reservoir) = id_reservoir {
            executor.set_id_reservoir(Arc::clone(reservoir));
        }
    }

    /// The statement's scope on the buffer: its writes pay the write throttle
    /// once, and its side-effect counts see what it created. What a statement
    /// that `may_write` writes is held to the constraints when it ends
    /// ([`UniInner::check_writes`]).
    pub(crate) fn statement_scope(&self, may_write: bool) -> StatementScope {
        let l0 = Arc::clone(&self.l0);
        if may_write {
            StatementScope::writing(l0)
        } else {
            StatementScope::begin(l0)
        }
    }

    /// The state of the store the transaction began in.
    pub(crate) fn state_seen(&self) -> Option<SeenState> {
        self.l0.read().state_seen.clone()
    }
}

/// The parameters of a session, which its statements read as `$session.<key>`.
///
/// Clones share the values. Every statement a session or one of its
/// transactions runs for a caller, prepared ones and Locy programs included,
/// takes its parameters from [`Self::bind`] when it starts, so all of them see
/// what is set at that moment.
#[derive(Clone, Debug, Default)]
pub(crate) struct SessionParams(Arc<std::sync::RwLock<HashMap<String, Value>>>);

impl SessionParams {
    pub(crate) fn new(values: HashMap<String, Value>) -> Self {
        Self(Arc::new(std::sync::RwLock::new(values)))
    }

    /// The store itself, which the session's facade reads and writes.
    pub(crate) fn store(&self) -> &Arc<std::sync::RwLock<HashMap<String, Value>>> {
        &self.0
    }

    /// A store of its own that starts with the values of this one.
    pub(crate) fn copied(&self) -> Self {
        Self::new(self.0.read().unwrap().clone())
    }

    /// `own`, what the caller bound to one statement, with these as `session`.
    ///
    /// A map the caller bound as `session` wins key by key. Every value is as
    /// a caller may bind it: a node, relationship or path is the map of its
    /// fields ([`Value::detached`]).
    ///
    /// # Errors
    ///
    /// [`UniError::InvalidArgument`] when the caller bound `session` to a value
    /// that is no map and the session has parameters: one of the two would be
    /// lost. Also for a value nested too deeply, which is refused before
    /// [`Value::detached`] walks it.
    pub(crate) fn bind(&self, own: HashMap<String, Value>) -> Result<HashMap<String, Value>> {
        uni_common::params::check_param_depth(&own)?;
        let mut bound = detached_params(own);
        let values = self.0.read().unwrap();
        if values.is_empty() {
            return Ok(bound);
        }
        uni_common::params::check_param_depth(
            values
                .iter()
                .map(|(key, value)| (format!("session.{key}"), value)),
        )?;
        let mut session = detached_params(values.clone());
        match bound.remove("session") {
            Some(Value::Map(of_caller)) => session.extend(of_caller),
            Some(_) => {
                return Err(UniError::InvalidArgument {
                    arg: "session".to_owned(),
                    message: "the session has parameters, which a statement reads as \
                              $session.<key>; bind a map as `session` to replace some of \
                              them, or use another name for this parameter"
                        .to_owned(),
                });
            }
            None => {}
        }
        bound.insert("session".to_owned(), Value::Map(session));
        Ok(bound)
    }
}

/// `params` as a caller may bind them: a node, relationship or path among
/// them is the map of its fields ([`Value::detached`]).
pub(crate) fn detached_params(params: HashMap<String, Value>) -> HashMap<String, Value> {
    params.into_iter().map(|(k, v)| (k, v.detached())).collect()
}

/// The plan cache a statement uses, and the counters of its hits.
#[derive(Clone, Copy)]
pub(crate) struct CacheUse<'a> {
    pub(crate) plans: &'a std::sync::Mutex<PlanCache>,
    pub(crate) metrics: Option<&'a PlanCacheMetrics>,
}

/// One Cypher statement to run, and everything that decides how.
pub(crate) struct StatementRun<'a> {
    pub(crate) cypher: &'a str,
    pub(crate) params: Params,
    /// What replaces the database's limits for this statement.
    pub(crate) overrides: QueryOverrides,
    pub(crate) cancel: CancelScope,
    /// The transaction (or Locy overlay) the statement runs in.
    pub(crate) tx: Option<TxView>,
    /// The session's setting; off in a transaction.
    pub(crate) replacement_scans: bool,
    /// Refuse a statement that does more than read.
    pub(crate) read_only: bool,
    pub(crate) plans: Option<CacheUse<'a>>,
    /// The names found free to write. The statements of one program share
    /// them, which may be one per derived fact: a plugin is asked about a name
    /// once for them all.
    pub(crate) free_names: FreeNames,
    /// When the statement began: its timeout counts from here.
    pub(crate) started: Instant,
}

impl<'a> StatementRun<'a> {
    /// `cypher` run on its own, under the database's limits, uncancelled.
    pub(crate) fn new(cypher: &'a str, params: Params) -> Self {
        Self {
            cypher,
            params,
            overrides: QueryOverrides::default(),
            cancel: CancelScope::default(),
            tx: None,
            replacement_scans: false,
            read_only: false,
            plans: None,
            free_names: FreeNames::default(),
            started: Instant::now(),
        }
    }

    fn timeout(&self, config: &UniConfig) -> Duration {
        self.overrides.timeout_or(config)
    }

    fn max_memory(&self, config: &UniConfig) -> usize {
        self.overrides.max_memory_or(config)
    }

    fn limits(&self, config: &UniConfig) -> Arc<uni_common::statement_limits::StatementLimits> {
        self.overrides.limits(config, &self.cancel)
    }
}

/// Where the time before the execution went.
#[derive(Clone, Copy, Debug, Default)]
struct FrontEnd {
    parse: Duration,
    plan: Duration,
    /// The plan came from the cache: nothing was parsed or planned.
    cache_hit: bool,
}

/// A statement ready to execute.
struct Planned {
    plan: LogicalPlan,
    env: Arc<PlannerEnv>,
    /// The snapshot a `VERSION AS OF` statement reads instead of the database.
    pinned: Option<Box<UniInner>>,
    front: FrontEnd,
}

/// Runs `work`, a statement from its planning on, which must read the state
/// `seen` and no other; see [`whole`].
async fn in_one_state<T>(seen: &SeenState, work: impl Future<Output = Result<T>>) -> Result<T> {
    let done = work.await;
    whole(seen, done)
}

/// What a statement begun in the state `seen` answers, having `done` its work.
///
/// Rows read from two states are not an answer, nor is what reading them failed
/// with, such as a table that is gone. Stopping it was not the restore's doing.
///
/// # Errors
///
/// `done`'s, and [`UniError::StoreRestored`] if the state was replaced since.
pub(crate) fn whole<T>(seen: &SeenState, done: Result<T>) -> Result<T> {
    if let Err(UniError::Cancelled | UniError::Timeout { .. }) = done {
        return done;
    }
    seen.check()?;
    done
}

/// The error of a session read that would write.
fn read_only_violation(cypher: &str) -> UniError {
    UniError::Query {
        message: "Session.query() is read-only. Mutation clauses (CREATE, MERGE, DELETE, SET, \
             REMOVE) and mutating procedures require a transaction. Use session.tx() to start \
             one, or session.run() for an administrative procedure such as \
             uni.admin.snapshot.restore()."
            .to_string(),
        query: Some(cypher.to_string()),
    }
}

impl UniInner {
    // ── Terminals ─────────────────────────────────────────────────────

    /// Runs a statement and collects its rows.
    ///
    /// # Errors
    ///
    /// A parse, planning or execution error, and the refusals of the
    /// statement's limits.
    pub(crate) async fn run_text(&self, run: StatementRun<'_>) -> Result<QueryResult> {
        let limits = run.limits(&self.config);
        run_statement(run.cypher, &run.params, limits, async {
            let seen = self.state_for(&run).await?;
            in_one_state(&seen, async {
                let planned = self.front_end(&run).await?;
                self.rows(planned, &run, &seen).await
            })
            .await
        })
        .await
    }

    /// Runs the parsed statement `ast`; `run.cypher` names it in errors.
    ///
    /// # Errors
    ///
    /// As [`Self::run_text`].
    pub(crate) async fn run_ast(&self, ast: Query, run: StatementRun<'_>) -> Result<QueryResult> {
        let limits = run.limits(&self.config);
        run_statement(run.cypher, &run.params, limits, async {
            let seen = self.state_for(&run).await?;
            in_one_state(&seen, async {
                let planned = self.plan_ast(ast, &run, Duration::ZERO, None).await?;
                self.rows(planned, &run, &seen).await
            })
            .await
        })
        .await
    }

    /// Runs `plan`, the planner's output under `env` before the
    /// statement-level rewrites, which reflect the live fork state.
    ///
    /// # Errors
    ///
    /// As [`Self::run_text`].
    pub(crate) async fn run_plan(
        &self,
        plan: LogicalPlan,
        env: PlannerEnv,
        run: StatementRun<'_>,
    ) -> Result<QueryResult> {
        let limits = run.limits(&self.config);
        run_statement(run.cypher, &run.params, limits, async {
            let seen = self.state_for(&run).await?;
            in_one_state(&seen, async {
                let planned = Planned {
                    plan: env.finish(plan),
                    env: Arc::new(env),
                    pinned: None,
                    front: FrontEnd::default(),
                };
                self.rows(planned, &run, &seen).await
            })
            .await
        })
        .await
    }

    /// Runs a statement and profiles its operators.
    ///
    /// # Errors
    ///
    /// As [`Self::run_text`]: the same limits apply.
    pub(crate) async fn profile_text(
        &self,
        run: StatementRun<'_>,
    ) -> Result<(QueryResult, ProfileOutput)> {
        let limits = run.limits(&self.config);
        run_statement(run.cypher, &run.params, limits, async {
            let seen = self.state_for(&run).await?;
            in_one_state(&seen, async {
                let planned = self.front_end(&run).await?;
                let db = planned.pinned.as_deref().unwrap_or(self);
                let executor = db.begin(&run, &planned.env, &seen)?;
                let writes = planned.plan.may_write();
                let _statement = run.tx.as_ref().map(|tx| tx.statement_scope(writes));
                let order = extract_projection_order(&planned.plan);
                let began = Instant::now();
                let (rows, mut profile) = db
                    .bounded(&run, async {
                        let done = executor.profile(planned.plan, &run.params).await?;
                        db.check_writes(run.tx.as_ref().filter(|_| writes)).await?;
                        anyhow::Ok(done)
                    })
                    .await?;
                // The one planning time an operator tree cannot show.
                profile.logical_planning_ms = planned.front.plan.as_secs_f64() * 1000.0;
                let exec_time = began.elapsed();
                let result = db.result(&run, &executor, rows, order, planned.front, exec_time)?;
                Ok((result, profile))
            })
            .await
        })
        .await
    }

    /// Opens a cursor over a statement, which runs as the cursor is read.
    ///
    /// # Errors
    ///
    /// A parse or planning error; the cursor reports the errors of the
    /// execution.
    pub(crate) async fn cursor_text(&self, run: StatementRun<'_>) -> Result<QueryCursor> {
        let limits = run.limits(&self.config);
        run_statement(run.cypher, &run.params, limits, async {
            let seen = self.state_for(&run).await?;
            in_one_state(&seen, async {
                let planned = self.front_end(&run).await?;
                let db = planned.pinned.as_deref().unwrap_or(self);
                let executor = db.begin(&run, &planned.env, &seen)?;
                Ok(db.build_guarded_cursor(executor, planned.plan, &run, seen.clone()))
            })
            .await
        })
        .await
    }

    /// Describes the plan of a statement without running it.
    ///
    /// A plan that writes is described too, whatever `run.read_only` says.
    ///
    /// # Errors
    ///
    /// A parse error, and what running the statement would refuse at planning,
    /// except for a parameter the caller did not supply.
    pub(crate) async fn explain_text(&self, run: StatementRun<'_>) -> Result<ExplainOutput> {
        let limits = run.limits(&self.config);
        run_statement(run.cypher, &run.params, limits, async {
            let seen = self.state_for(&run).await?;
            in_one_state(&seen, async {
                let (ast, names) =
                    uni_cypher::parse_with_parameters(run.cypher).map_err(into_parse_error)?;
                let (ast, spec) = split_time_travel(ast);
                let pinned = match &spec {
                    Some(spec) => Some(Box::new(self.pinned_at(spec).await?)),
                    None => None,
                };
                pinned
                    .as_deref()
                    .unwrap_or(self)
                    .explain_ast(ast, &names, &run)
                    .await
            })
            .await
        })
        .await
    }

    // ── The state it reads ────────────────────────────────────────────

    /// The state of the store `run` reads, asked for before it is planned.
    ///
    /// Waits while a snapshot restore replaces the state, within the
    /// statement's deadline. A statement of a transaction is in the state the
    /// transaction began in, and one on a view of a flush's manifest in the
    /// state the view was made in; neither waits for another.
    ///
    /// # Errors
    ///
    /// [`UniError::StoreRestored`] if the state of the transaction or view was
    /// replaced, and [`UniError::WriterFenced`] after a restore that did not
    /// finish.
    async fn state_for(&self, run: &StatementRun<'_>) -> Result<SeenState> {
        // A read-only handle picks up newer flushes.
        self.storage.refresh_read_cut().await;
        if let Some(seen) = run.tx.as_ref().and_then(TxView::state_seen) {
            seen.check()?;
            return Ok(seen);
        }
        if let Some(seen) = self.storage.history_seen() {
            seen.check()?;
            return Ok(seen.clone());
        }
        let states = self.storage.store_states();
        let seen = states.seen();
        if seen.check().is_ok() {
            return Ok(seen);
        }
        self.bounded(run, states.settled()).await
    }

    // ── Planning ──────────────────────────────────────────────────────

    /// Everything before the execution, from the statement's text.
    async fn front_end(&self, run: &StatementRun<'_>) -> Result<Planned> {
        if let Some(planned) = self.cached(run)? {
            return Ok(planned);
        }
        let began = Instant::now();
        let (ast, names) =
            uni_cypher::parse_with_parameters(run.cypher).map_err(into_parse_error)?;
        let parse = began.elapsed();
        self.check_statement_parameters(&ast, &names, &run.params, run.cypher)?;
        if run.read_only {
            let plugins = uni_query::PluginContext::current_or(Some(self.plugin_registry.clone()));
            uni_query::validate_read_only_with(&ast, &|name| {
                crate::api::plugins::procedure_is_write(&plugins, name)
            })
            .map_err(|_| read_only_violation(run.cypher))?;
        }
        self.plan_ast(ast, run, parse, Some(names)).await
    }

    /// The plan the cache holds for this statement, checked for this run.
    fn cached(&self, run: &StatementRun<'_>) -> Result<Option<Planned>> {
        let Some(CacheUse { plans, metrics }) = run.plans else {
            return Ok(None);
        };
        let version = self.plan_version(&uni_query::PluginContext::current());
        // A brief lock; the plan is copied after its release.
        let hit = plans.lock().ok().and_then(|mut plans| {
            let key = plans.effective_key(plan_cache_key(run.cypher), &run.params);
            plans.get(key, run.cypher, version).map(|entry| {
                (
                    Arc::clone(&entry.plan),
                    Arc::clone(&entry.parameters),
                    Arc::clone(&entry.procedures),
                )
            })
        });
        if let Some(metrics) = metrics {
            let counter = if hit.is_some() {
                &metrics.hits
            } else {
                &metrics.misses
            };
            counter.fetch_add(1, Ordering::Relaxed);
        }
        let Some((plan, parameters, procedures)) = hit else {
            return Ok(None);
        };
        // The statement only read when it was cached; a procedure it calls may
        // have been declared again since, with another mode.
        if run.read_only && !procedures.is_empty() {
            let plugins = uni_query::PluginContext::current_or(Some(self.plugin_registry.clone()));
            if procedures
                .iter()
                .any(|name| crate::api::plugins::procedure_is_write(&plugins, name))
            {
                return Err(read_only_violation(run.cypher));
            }
        }
        check_parameters(&parameters, |name| run.params.contains_key(name))?;
        let env = self.statement_env(run);
        Ok(Some(Planned {
            plan: env.finish(Arc::unwrap_or_clone(plan)),
            env,
            pinned: None,
            // Zero, and right: neither phase ran.
            front: FrontEnd {
                cache_hit: true,
                ..FrontEnd::default()
            },
        }))
    }

    /// Plans `ast`. With `names`, the parameters its text references, the plan
    /// is offered to the cache.
    async fn plan_ast(
        &self,
        ast: Query,
        run: &StatementRun<'_>,
        parse: Duration,
        names: Option<Vec<String>>,
    ) -> Result<Planned> {
        let (ast, spec) = split_time_travel(ast);
        let pinned = match &spec {
            Some(_) if run.tx.is_some() => {
                return Err(UniError::Query {
                    message: "Time-travel queries are not supported within transactions"
                        .to_string(),
                    query: Some(run.cypher.to_string()),
                });
            }
            Some(spec) => {
                self.validate_time_travel(&ast, run.cypher)?;
                Some(Box::new(self.pinned_at(spec).await?))
            }
            None => None,
        };
        let mut env = pinned.as_deref().unwrap_or(self).statement_env(run);

        let began = Instant::now();
        let types = self.new_types_read_back(&ast, &env.schema);
        if !types.is_empty() {
            // The plan is dropped: it only finds what the planner refuses,
            // before the names enter the catalog.
            env.planner()
                .plan_statement(ast.clone())
                .map_err(|e| into_query_error(e, run.cypher))?;
            self.name_types(&types)
                .map_err(|e| into_query_error(e, run.cypher))?;
            env = self.statement_env(run);
        }
        // A plan of a snapshot is not the statement's plan. Nor is a deep plan
        // kept: the cache drops an entry on whatever stack the statement that
        // evicts it has.
        let cache = run
            .plans
            .zip(names)
            .filter(|_| pinned.is_none() && stack_for(run.cypher) == 0);
        let plan = match cache {
            Some((cache, names)) => self.plan_and_cache(ast, run, &env, cache, names)?,
            None => env
                .planner()
                .plan_statement(ast)
                .map_err(|e| into_query_error(e, run.cypher))?,
        };
        let plan = env.finish(plan);
        Ok(Planned {
            plan,
            env,
            pinned,
            front: FrontEnd {
                parse,
                plan: began.elapsed(),
                cache_hit: false,
            },
        })
    }

    /// Plans `ast` and caches the plan as it is before the statement-level
    /// rewrites, which run on every execution.
    fn plan_and_cache(
        &self,
        ast: Query,
        run: &StatementRun<'_>,
        env: &PlannerEnv,
        cache: CacheUse<'_>,
        names: Vec<String>,
    ) -> Result<LogicalPlan> {
        // Read before planning: a schema or a plugin changed since misses the
        // entry. The schema is the one `env` plans over.
        let version = PlanVersion {
            schema: env.schema.schema_version,
            ..self.plan_version(&uni_query::PluginContext::current())
        };
        let procedures = uni_query::called_procedures(&ast).into();
        let planner = env.planner();
        let plan = Arc::new(
            planner
                .plan_statement(ast)
                .map_err(|e| into_query_error(e, run.cypher))?,
        );
        if let Ok(mut plans) = cache.plans.lock() {
            // The key has the values of the LIMIT/SKIP parameters baked into
            // the plan, so another value never gets this plan.
            let text_key = plan_cache_key(run.cypher);
            plans.note_folded_params(text_key, planner.folded_limit_skip_params());
            let key = plans.effective_key(text_key, &run.params);
            plans.insert(
                key,
                PlanCacheEntry {
                    plan: Arc::clone(&plan),
                    query: run.cypher.to_string(),
                    parameters: names.into(),
                    procedures,
                    version,
                    hit_count: 0,
                },
            );
        }
        Ok(Arc::unwrap_or_clone(plan))
    }

    /// The relationship types `ast` writes and may read again that `schema`
    /// does not know yet.
    ///
    /// A plan names the types a pattern without one walks, so a pattern behind
    /// the write of a new type is planned only once the type has its id (see
    /// [`Self::name_types`]). It found nothing in its own statement otherwise.
    pub(crate) fn new_types_read_back(
        &self,
        ast: &Query,
        schema: &uni_common::core::schema::Schema,
    ) -> Vec<String> {
        let mut types = uni_cypher::visit::types_written_and_read(ast);
        types.retain(|name| schema.edge_type_id_unified(name).is_none());
        types
    }

    /// Gives each of `types` its id, as the first edge of the type would.
    ///
    /// The names stay provisional until such an edge is committed.
    ///
    /// # Errors
    ///
    /// Fails for a name that no relationship type can have.
    pub(crate) fn name_types(&self, types: &[String]) -> anyhow::Result<()> {
        for name in types {
            self.schema.edge_type_id_for_write(name)?;
        }
        Ok(())
    }

    /// The planning environment of `run` on this instance.
    fn statement_env(&self, run: &StatementRun<'_>) -> Arc<PlannerEnv> {
        let mut env = self.planner_env(
            ParamBinding::bound(run.params.clone()),
            run.replacement_scans && run.tx.is_none(),
        );
        env.free_names = run.free_names.clone();
        Arc::new(env)
    }

    async fn explain_ast(
        &self,
        ast: Query,
        names: &[String],
        run: &StatementRun<'_>,
    ) -> Result<ExplainOutput> {
        let env = self.statement_env(run);
        // Finished, so the output shows the operators the executor picks.
        let plan = env.finish(
            env.planner()
                .plan_statement(ast)
                .map_err(|e| into_query_error(e, run.cypher))?,
        );
        // Refuse what running the statement would refuse at planning (an
        // unknown function, an argument type a plugin never accepts): the
        // physical plan is built and dropped, nothing runs.
        //
        // EXPLAIN describes the plan for any parameter values, so a parameter
        // the caller did not supply is checked as NULL, and a refusal that
        // comes from such a parameter (its absence, or NULL where a value is
        // required) is not EXPLAIN's to raise; running the statement raises
        // it.
        let executor = self.statement_executor(run.overrides.apply(&self.config), &env);
        let inner = match &plan {
            LogicalPlan::Explain { plan } => plan.as_ref(),
            other => other,
        };
        let missing: Vec<&String> = names
            .iter()
            .filter(|name| !run.params.contains_key(name))
            .collect();
        let mut supplied = run.params.clone();
        for name in &missing {
            supplied.insert((*name).clone(), Value::Null);
        }
        if let Err(e) = executor
            .check_plan(inner, &self.properties, &supplied)
            .await
        {
            let err = into_query_error(e, run.cypher);
            let from_missing = matches!(err, UniError::ParameterMissing { .. })
                || missing
                    .iter()
                    .any(|name| err.to_string().contains(&format!("${name}")));
            if !from_missing {
                return Err(err);
            }
        }
        env.planner()
            .explain_logical_plan(&plan)
            .map_err(|e| into_query_error(e, run.cypher))
    }

    // ── Execution ─────────────────────────────────────────────────────

    /// The executor of `run`, about to start.
    ///
    /// # Errors
    ///
    /// [`UniError::HookRejected`] when an `on_execute_start` hook refuses the
    /// statement.
    fn begin(
        &self,
        run: &StatementRun<'_>,
        env: &Arc<PlannerEnv>,
        seen: &SeenState,
    ) -> Result<uni_query::Executor> {
        // The limits go in before planning the operators: the memory pool and
        // every operator's deadline are built from the configuration.
        let mut executor = self.statement_executor(run.overrides.apply(&self.config), env);
        if let Some(tx) = &run.tx {
            tx.install(&mut executor);
        }
        executor.set_state_seen(seen.clone());
        run.cancel.begin_execution(run.cypher)?;
        run.cancel.install(&mut executor);
        Ok(executor)
    }

    /// Races `work` against the statement's cancellation and deadline.
    ///
    /// The token given to the executor is not enough: only operators that check
    /// it stop, and no scan, join or traversal does.
    async fn bounded<T, E>(
        &self,
        run: &StatementRun<'_>,
        work: impl Future<Output = std::result::Result<T, E>>,
    ) -> Result<T>
    where
        E: std::fmt::Display + Send + Sync + 'static,
    {
        let timeout = run.timeout(&self.config);
        let deadline = uni_common::deadline::deadline_after(run.started, timeout);
        let remaining = deadline.saturating_duration_since(Instant::now());
        let done = tokio::select! {
            // A scope cancelled already wins over the first poll.
            biased;
            () = run.cancel.cancelled() => return Err(UniError::Cancelled),
            done = tokio::time::timeout(remaining, work) => done
                .map_err(|_| query_timed_out_error(timeout))?
                .map_err(|e| {
                    into_execution_error(e, run.cypher, timeout, run.max_memory(&self.config))
                })?,
        };
        // The timer does not fire for work that completes in its first poll.
        if Instant::now() > deadline {
            return Err(query_timed_out_error(timeout));
        }
        Ok(done)
    }

    /// Holds what a statement wrote through `tx` to the constraints, once all
    /// its clauses have run.
    ///
    /// # Errors
    ///
    /// [`UniError::Constraint`] for a row that violates one; a failed read.
    pub(crate) async fn check_writes(&self, tx: Option<&TxView>) -> anyhow::Result<()> {
        match (tx, &self.writer) {
            (Some(tx), Some(writer)) => writer.check_statement_writes(&tx.l0).await,
            _ => Ok(()),
        }
    }

    /// Executes `planned` and collects its rows.
    async fn rows(
        &self,
        planned: Planned,
        run: &StatementRun<'_>,
        seen: &SeenState,
    ) -> Result<QueryResult> {
        let Planned {
            plan,
            env,
            pinned,
            front,
        } = planned;
        let db = pinned.as_deref().unwrap_or(self);
        let executor = db.begin(run, &env, seen)?;
        let writes = plan.may_write();
        let _statement = run.tx.as_ref().map(|tx| tx.statement_scope(writes));
        let order = extract_projection_order(&plan);
        let began = Instant::now();
        let rows = db
            .bounded(run, async {
                let rows = executor.execute(plan, &db.properties, &run.params).await?;
                db.check_writes(run.tx.as_ref().filter(|_| writes)).await?;
                anyhow::Ok(rows)
            })
            .await?;
        db.result(run, &executor, rows, order, front, began.elapsed())
    }

    /// The result of an execution that returned `rows`.
    ///
    /// # Errors
    ///
    /// [`UniError::MemoryLimitExceeded`] for rows larger than the statement's
    /// memory limit.
    fn result(
        &self,
        run: &StatementRun<'_>,
        executor: &uni_query::Executor,
        rows: Vec<HashMap<String, Value>>,
        order: Option<Vec<String>>,
        front: FrontEnd,
        exec_time: Duration,
    ) -> Result<QueryResult> {
        enforce_memory_limit(&rows, run.max_memory(&self.config))?;
        let columns = columns_for_results(&rows, order)?;
        let rows = rows_for_results(rows, &columns, true)?;
        let metrics = QueryMetrics {
            parse_time: front.parse,
            plan_time: front.plan,
            exec_time,
            total_time: run.started.elapsed(),
            rows_returned: rows.len(),
            plan_cache_hit: front.cache_hit,
            ..Default::default()
        };
        let mut result = QueryResult::new(columns.names, rows, executor.take_warnings(), metrics);
        result.set_counters(executor.take_counters());
        result.set_declined_reasons(executor.take_declined_reasons());
        Ok(result)
    }
}
