// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Prepared statements for repeated query and Locy program execution.
//!
//! `PreparedQuery` caches the parsed AST and logical plan so that repeated
//! executions skip the parse and plan phases. `PreparedLocy` caches the
//! compiled program. Both transparently refresh if the schema changes.

use std::collections::HashMap;
use std::sync::Arc;

use crate::api::UniInner;
use crate::api::hooks::{QueryType, SessionHook};
use crate::api::impl_locy::{LocyRuleRegistry, map_compile_error, merge_registered_rules};
use crate::api::locy_result::LocyResult;
use crate::api::statement_stack::{limits, run_statement, stack_for, stack_for_locy};
use crate::api::tx_gate::{Statement, TxGate};
use uni_common::{Result, UniError, Value};
use uni_locy::LocyConfig;
use uni_query::QueryResult;
use uni_query::deep_stack::{self, DropOnStack};

/// Authorization + before-query-hook context captured from the preparing
/// `Session`/`Transaction`, so each prepared execution re-runs the same guards
/// the live `Session::query` / `Transaction::execute` paths apply.
///
/// Without this, a `PreparedQuery` executed an `AuthzPolicy`-governed statement
/// (and fired before-query hooks) only at prepare time — never on the repeated
/// executions, letting a cached handle bypass authorization (review #5b).
pub(crate) struct PreparedGuards {
    /// The preparing session's or transaction's plugin context: every
    /// execution runs under it, as the live paths do, so a procedure the
    /// statement calls sees the caller's principal at its capability gate and
    /// a plugin registered on the session resolves as it does through
    /// `Session::query`.
    plugins: uni_query::PluginContext,
    hooks: Vec<Arc<dyn SessionHook>>,
    session_id: String,
}

impl PreparedGuards {
    /// Build the guard context of the preparing session or transaction.
    pub(crate) fn new(
        plugins: uni_query::PluginContext,
        hooks: Vec<Arc<dyn SessionHook>>,
        session_id: String,
    ) -> Self {
        Self {
            plugins,
            hooks,
            session_id,
        }
    }

    /// Run authorization and before-query hooks against `db`.
    ///
    /// The statement `ast` is classified now, not when it was prepared: a
    /// procedure it calls may have been declared again since, with a mode
    /// that needs another verb.
    fn run(
        &self,
        db: &UniInner,
        cypher: &str,
        ast: &uni_query::CypherQuery,
        params: &HashMap<String, Value>,
    ) -> Result<()> {
        db.judge(self.plugins.clone()).statement(cypher, ast)?;
        crate::api::session::run_before_query_hooks_raw(
            db,
            &self.hooks,
            &self.session_id,
            cypher,
            QueryType::Cypher,
            params,
        )
    }
}

// ── PreparedQuery ─────────────────────────────────────────────────

/// Interior state for schema-staleness detection.
struct PreparedQueryInner {
    ast: uni_query::CypherQuery,
    /// Planned under `env`, before the statement-level rewrites (applied per
    /// execution). A `SKIP`/`LIMIT` parameter is a `CountExpr::Param`,
    /// resolved against each execution's parameters.
    plan: uni_query::LogicalPlan,
    /// The environment the plan was built under, with deferred parameters.
    /// Each execution binds its parameters into a copy of it, so the
    /// executor, PROFILE and every subquery plan under the same settings.
    env: uni_query::PlannerEnv,
    schema_version: u32,
}

/// A prepared Cypher query with a cached logical plan.
///
/// Created via [`Session::prepare()`](crate::api::session::Session::prepare)
/// (read-only) or [`Transaction::prepare()`](crate::api::transaction::Transaction::prepare)
/// (bound to the transaction). The plan is cached and reused across executions;
/// if the database schema changes, the plan is automatically regenerated.
///
/// A transaction-bound query is a statement of its transaction: once the
/// transaction ended, expired or became rollback-only, `execute` is refused as
/// a live statement is, and a failed `execute` makes it rollback-only.
///
/// All methods take `&self`, so a `PreparedQuery` can be shared across
/// threads via `Arc<PreparedQuery>`.
pub struct PreparedQuery {
    db: Arc<UniInner>,
    query_text: String,
    /// `Some` for a transaction-bound query (writes allowed, routed to the
    /// tx's L0 through the gate every statement passes); `None` for a session-prepared query (validated read-only).
    tx: Option<Arc<TxGate>>,
    /// The scope this statement executes under, captured from the session or
    /// transaction that prepared it. Without it a prepared query would be the
    /// one execution path `cancel()` could not reach.
    cancel: crate::api::impl_query::CancelScope,
    /// The default query timeout of the session or transaction that
    /// prepared it (a session template's), for executions that set none.
    query_timeout: Option<std::time::Duration>,
    /// Authorization + before-query-hook context, replayed on every execution.
    guards: PreparedGuards,
    /// Every parameter the query references, checked on each execution.
    parameters: Vec<String>,
    inner: std::sync::RwLock<DropOnStack<PreparedQueryInner>>,
}

impl std::fmt::Debug for PreparedQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedQuery")
            .field("query_text", &self.query_text)
            .field("tx_bound", &self.tx.is_some())
            .finish()
    }
}

impl PreparedQuery {
    /// Create a read-only prepared query for a session.
    ///
    /// # Errors
    /// Returns an error if the Cypher fails to parse or plan, or if it contains
    /// a mutation — session-prepared queries are read-only (mutations require a
    /// transaction, which provides isolation, WAL protection, and commit hooks).
    pub(crate) async fn new(
        db: Arc<UniInner>,
        cypher: &str,
        guards: PreparedGuards,
        cancel: crate::api::impl_query::CancelScope,
        query_timeout: Option<std::time::Duration>,
        replacement_scans: bool,
    ) -> Result<Self> {
        let (ast, parameters) = parse_cypher_with_parameters(cypher)?;
        // Session-prepared queries must be read-only, mirroring `Session::query`
        // — including its procedure classification, so a registered write
        // procedure is refused here as it is there.
        check_session_read_only(&ast, cypher, &guards.plugins)?;
        Self::build(
            db,
            cypher,
            (ast, parameters),
            None,
            guards,
            (cancel, query_timeout),
            replacement_scans,
        )
    }

    /// Create a transaction-bound prepared query (mutations allowed, routed to
    /// the transaction's private L0).
    pub(crate) async fn new_tx_bound(
        db: Arc<UniInner>,
        cypher: &str,
        gate: Arc<TxGate>,
        guards: PreparedGuards,
        cancel: crate::api::impl_query::CancelScope,
        query_timeout: Option<std::time::Duration>,
    ) -> Result<Self> {
        let parsed = parse_cypher_with_parameters(cypher)?;
        // A transaction's statements plan with replacement scans off, as its
        // other paths do.
        Self::build(
            db,
            cypher,
            parsed,
            Some(gate),
            guards,
            (cancel, query_timeout),
            false,
        )
    }

    /// Plan `ast` and assemble the prepared query.
    fn build(
        db: Arc<UniInner>,
        cypher: &str,
        (ast, parameters): (uni_query::CypherQuery, Vec<String>),
        tx: Option<Arc<TxGate>>,
        guards: PreparedGuards,
        (cancel, query_timeout): (
            crate::api::impl_query::CancelScope,
            Option<std::time::Duration>,
        ),
        replacement_scans: bool,
    ) -> Result<Self> {
        let schema_version = db.schema.schema().schema_version;
        // Planned before the parameters exist: `LIMIT $k` stays a parameter
        // until execution instead of failing as "not a constant integer".
        let env = db.planner_env(uni_query::ParamBinding::Deferred, replacement_scans);
        // Planned under the caller's plugin context, as a live statement is.
        let stack = stack_for(cypher);
        let timeout = query_timeout.unwrap_or(db.config.query_timeout);
        let plan = guards
            .plugins
            .sync_scope(|| {
                limits(timeout, db.config.max_query_memory, &cancel)
                    .enter(|| deep_stack::run(stack, || env.planner().plan(ast.clone())))
            })
            .map_err(|e| crate::api::impl_query::into_query_error(e, cypher))?;

        Ok(Self {
            db,
            query_text: cypher.to_string(),
            tx,
            guards,
            cancel,
            query_timeout,
            parameters,
            inner: std::sync::RwLock::new(DropOnStack::new(
                PreparedQueryInner {
                    ast,
                    plan,
                    env,
                    schema_version,
                },
                stack,
            )),
        })
    }

    /// Execute the prepared query with the given parameters.
    ///
    /// If the schema has changed since preparation, the query is
    /// transparently re-planned before execution.
    pub async fn execute(&self, params: &[(&str, Value)]) -> Result<QueryResult> {
        let param_map: HashMap<String, Value> = params
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        self.execute_with_params(param_map).await
    }

    /// Shared execution for both `execute` and the binder.
    ///
    /// A transaction-bound query routes through the tx write path so its reads
    /// see uncommitted writes and its writes land in the tx's L0; a session
    /// query runs the cached read-only plan against the committed store.
    async fn execute_with_params(&self, params: HashMap<String, Value>) -> Result<QueryResult> {
        match &self.tx {
            Some(gate) => {
                let statement = gate.enter()?;
                let result = self.execute_as(Some(&statement), params).await;
                statement.finish(result)
            }
            None => self.execute_as(None, params).await,
        }
    }

    /// Execute as `statement` of the transaction this query is bound to, or on
    /// its own.
    async fn execute_as(
        &self,
        statement: Option<&Statement>,
        params: HashMap<String, Value>,
    ) -> Result<QueryResult> {
        // Re-run authorization + before-query hooks on every execution, matching
        // the live `Session::query` / `Transaction::execute` paths — a cached
        // prepared handle must not bypass an `AuthzPolicy` or hook (review #5b).
        deep_stack::run(stack_for(&self.query_text), || {
            let inner = self.inner.read().unwrap();
            self.guards
                .run(&self.db, &self.query_text, &inner.ast, &params)?;
            if statement.is_none() {
                check_session_read_only(&inner.ast, &self.query_text, &self.guards.plugins)?;
            }
            Ok::<_, UniError>(())
        })?;
        crate::api::impl_query::check_parameters(&self.parameters, |name| {
            params.contains_key(name)
        })?;
        if let Some(statement) = statement {
            statement
                .gate()
                .lock_for_update(&self.query_text, &params)
                .await?;
        }
        let params = uni_common::Params::from(params);
        // Execute under the preparing caller's plugin context, as the live
        // paths do.
        let limits = self.limits();
        self.guards
            .plugins
            .scope(run_statement(
                &self.query_text,
                &params.clone(),
                limits,
                self.execute_unguarded(statement, params),
            ))
            .await
    }

    /// The limits an execution starting now is held to.
    fn limits(&self) -> Arc<uni_common::statement_limits::StatementLimits> {
        crate::api::impl_query::QueryOverrides::new(self.query_timeout, None)
            .limits(&self.db.config, &self.cancel)
    }

    /// Execute after the guards have passed: through the transaction's L0 when
    /// bound to one, else the cached read-only plan.
    async fn execute_unguarded(
        &self,
        statement: Option<&Statement>,
        params: uni_common::Params,
    ) -> Result<QueryResult> {
        if let Some(statement) = statement {
            let tx = statement.view();
            return self
                .db
                .execute_internal_with_tx_l0(
                    &self.query_text,
                    params,
                    tx.l0,
                    Some(tx.id_reservoir),
                    tx.snapshot,
                    self.cancel.for_execution(),
                    crate::api::impl_query::QueryOverrides::new(self.query_timeout, None),
                )
                .await;
        }

        self.ensure_plan_fresh()?;
        let (plan, env) = {
            let inner = self.inner.read().unwrap();
            let env = inner
                .env
                .with_params(uni_query::ParamBinding::bound(params.clone()));
            (inner.plan.clone(), Arc::new(env))
        };

        self.db
            .execute_plan_internal(
                plan,
                &env,
                &self.query_text,
                params,
                crate::api::impl_query::QueryOverrides::new(self.query_timeout, None)
                    .apply(&self.db.config),
                self.cancel.for_execution(),
            )
            .await
    }

    /// Fluent parameter builder for executing a prepared query.
    pub fn bind(&self) -> PreparedQueryBinder<'_> {
        PreparedQueryBinder {
            prepared: self,
            params: HashMap::new(),
        }
    }

    /// The original query text.
    pub fn query_text(&self) -> &str {
        &self.query_text
    }

    /// Re-plan the query if the schema has changed.
    fn ensure_plan_fresh(&self) -> Result<()> {
        let current_version = self.db.schema.schema().schema_version;

        // Fast path: read lock only
        {
            let inner = self.inner.read().unwrap();
            if inner.schema_version == current_version {
                return Ok(());
            }
        }

        // Slow path: write lock with double-check
        let mut inner = self.inner.write().unwrap();
        if inner.schema_version == current_version {
            return Ok(());
        }

        // A fresh environment over the new schema, keeping the settings the
        // statement was prepared with.
        let env = self.db.planner_env(
            uni_query::ParamBinding::Deferred,
            inner.env.replacement_scans,
        );
        // Runs under `run_statement`, as all of an execution does.
        inner.plan = env
            .planner()
            .plan(inner.ast.clone())
            .map_err(|e| crate::api::impl_query::into_query_error(e, &self.query_text))?;
        inner.env = env;
        inner.schema_version = current_version;
        Ok(())
    }
}

/// Fluent parameter builder for executing a [`PreparedQuery`].
pub struct PreparedQueryBinder<'a> {
    prepared: &'a PreparedQuery,
    params: HashMap<String, Value>,
}

impl<'a> PreparedQueryBinder<'a> {
    /// Bind a named parameter.
    pub fn param<K: Into<String>, V: Into<Value>>(mut self, key: K, value: V) -> Self {
        self.params.insert(key.into(), value.into());
        self
    }

    /// Execute with the bound parameters.
    pub async fn execute(self) -> Result<QueryResult> {
        self.prepared.execute_with_params(self.params).await
    }
}

/// Refuse a session-prepared statement that does anything but read, its
/// procedures judged by the modes they are declared with now.
fn check_session_read_only(
    ast: &uni_query::CypherQuery,
    cypher: &str,
    plugins: &uni_query::PluginContext,
) -> Result<()> {
    // The walk recurses as deep as the statement does.
    deep_stack::run(stack_for(cypher), || {
        uni_query::validate_read_only_with(ast, &|name| {
            crate::api::plugins::procedure_is_write(plugins, name)
        })
    })
    .map_err(|_| UniError::Query {
        message: "Prepared session query is read-only. Mutation clauses (CREATE, MERGE, \
                  DELETE, SET, REMOVE) and mutating procedures require a transaction. Use \
                  session.tx().prepare()."
            .to_string(),
        query: Some(cypher.to_string()),
    })
}

/// Parse Cypher into an AST and the parameters it references, mapping the
/// error into a [`UniError::Parse`].
fn parse_cypher_with_parameters(cypher: &str) -> Result<(uni_query::CypherQuery, Vec<String>)> {
    uni_cypher::parse_with_parameters(cypher).map_err(|e| UniError::Parse {
        message: e.to_string(),
        position: None,
        line: None,
        column: None,
        context: Some(cypher.to_string()),
    })
}

// ── PreparedLocy ──────────────────────────────────────────────────

/// Interior state for schema-staleness detection.
struct PreparedLocyInner {
    compiled: uni_locy::CompiledProgram,
    /// Every parameter the program's text references, in order of first
    /// appearance.
    parameters: Vec<String>,
    schema_version: u32,
}

/// A prepared Locy program with a cached compiled program.
///
/// Created via [`Session::prepare_locy()`](crate::api::session::Session::prepare_locy)
/// or [`Transaction::prepare_locy()`](crate::api::transaction::Transaction::prepare_locy).
/// The compiled program is cached and reused across executions. If the database
/// schema changes, the program is automatically recompiled.
///
/// A session-prepared program runs as `session.locy` does: it reads the
/// shared graph and returns its writes as a `DerivedFactSet`. A
/// transaction-prepared program runs as `tx.locy` does: it reads the
/// transaction's uncommitted writes and pinned snapshot, its writes land in
/// the transaction, and it runs under the transaction's cancellation scope.
/// It obeys the transaction's state as a transaction-bound [`PreparedQuery`]
/// does, except that a failed execution makes the transaction rollback-only
/// only if it had written.
///
/// All methods take `&self`, so a `PreparedLocy` can be shared across
/// threads via `Arc<PreparedLocy>`.
pub struct PreparedLocy {
    db: Arc<UniInner>,
    rule_registry: Arc<std::sync::RwLock<LocyRuleRegistry>>,
    program_text: String,
    /// `Some` for a transaction-prepared program: the gate every execution
    /// passes, and reads and writes the transaction through.
    tx: Option<Arc<TxGate>>,
    /// The scope every execution runs under: the transaction's for a
    /// transaction-prepared program.
    cancel: crate::api::impl_query::CancelScope,
    /// The plugin context of the session or transaction that prepared the
    /// program: it is compiled against its registries, every execution runs
    /// under it and is authorized for its principal.
    plugins: uni_query::PluginContext,
    /// The default query timeout of the session or transaction that
    /// prepared it, the evaluation timeout when none is set.
    query_timeout: Option<std::time::Duration>,
    inner: std::sync::RwLock<PreparedLocyInner>,
}

impl PreparedLocy {
    /// Create a new prepared Locy program.
    pub(crate) fn new(
        db: Arc<UniInner>,
        rule_registry: Arc<std::sync::RwLock<LocyRuleRegistry>>,
        program: &str,
        plugins: uni_query::PluginContext,
        query_timeout: Option<std::time::Duration>,
    ) -> Result<Self> {
        Self::build(
            db,
            rule_registry,
            program,
            None,
            // A session-prepared program is owned by the instance, not a
            // session, so it has no enclosing scope to inherit.
            crate::api::impl_query::CancelScope::default(),
            (plugins, query_timeout),
        )
    }

    /// Create a Locy program prepared in a transaction: every execution
    /// reads and writes through `gate` and runs under `cancel`.
    pub(crate) fn new_tx_bound(
        db: Arc<UniInner>,
        rule_registry: Arc<std::sync::RwLock<LocyRuleRegistry>>,
        program: &str,
        gate: Arc<TxGate>,
        cancel: crate::api::impl_query::CancelScope,
        plugins: uni_query::PluginContext,
        query_timeout: Option<std::time::Duration>,
    ) -> Result<Self> {
        Self::build(
            db,
            rule_registry,
            program,
            Some(gate),
            cancel,
            (plugins, query_timeout),
        )
    }

    fn build(
        db: Arc<UniInner>,
        rule_registry: Arc<std::sync::RwLock<LocyRuleRegistry>>,
        program: &str,
        tx: Option<Arc<TxGate>>,
        cancel: crate::api::impl_query::CancelScope,
        (plugins, query_timeout): (uni_query::PluginContext, Option<std::time::Duration>),
    ) -> Result<Self> {
        let (compiled, parameters) = compile_locy_with_registry(program, &rule_registry, &plugins)?;
        let schema_version = db.schema.schema().schema_version;

        Ok(Self {
            db,
            rule_registry,
            program_text: program.to_string(),
            tx,
            cancel,
            plugins,
            query_timeout,
            inner: std::sync::RwLock::new(PreparedLocyInner {
                compiled,
                parameters,
                schema_version,
            }),
        })
    }

    /// Execute the prepared Locy program with the given parameters.
    ///
    /// Uses the cached compiled program. If the schema has changed since
    /// preparation, the program is automatically recompiled before execution.
    pub async fn execute(&self, params: &[(&str, Value)]) -> Result<LocyResult> {
        let param_map: HashMap<String, Value> = params
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect();
        self.execute_internal(param_map).await
    }

    /// Fluent parameter builder for executing a prepared Locy program.
    pub fn bind(&self) -> PreparedLocyBinder<'_> {
        PreparedLocyBinder {
            prepared: self,
            params: HashMap::new(),
        }
    }

    /// The original program text.
    pub fn program_text(&self) -> &str {
        &self.program_text
    }

    /// Internal execution with a parameter map.
    async fn execute_internal(&self, params: HashMap<String, Value>) -> Result<LocyResult> {
        match &self.tx {
            Some(gate) => {
                let statement = gate.enter()?;
                let result = self.execute_as(Some(&statement), params).await;
                statement.finish_program(result)
            }
            None => self.execute_as(None, params).await,
        }
    }

    /// Execute as `statement` of the transaction this program is bound to, or
    /// on its own.
    async fn execute_as(
        &self,
        statement: Option<&Statement>,
        params: HashMap<String, Value>,
    ) -> Result<LocyResult> {
        self.ensure_compiled_fresh()?;

        // Clone the compiled program and merge rules
        let (mut compiled, parameters) = {
            let inner = self.inner.read().unwrap();
            (inner.compiled.clone(), inner.parameters.clone())
        };

        // Merge registered rules (same logic as evaluate_with_config)
        merge_registered_rules(&mut compiled, &self.rule_registry.read().unwrap())
            .map_err(map_compile_error)?;
        // Before evaluation, every missing name at once, the merged rules'
        // included (as `evaluate_with_config` does).
        crate::api::impl_locy::check_program_parameters(&parameters, &compiled, &params)?;

        // Build config with params and session-level semantics
        let config = LocyConfig {
            params,
            timeout: self.query_timeout,
            ..LocyConfig::default()
        };

        // A transaction-prepared program is `tx.locy`: reads and writes go
        // through the transaction's L0, under its current snapshot (read
        // live, as `PreparedQuery` does: it is pinned at the transaction's
        // first read and released at commit or rollback).
        let (tx_l0, read_snapshot) = match statement.map(Statement::view) {
            Some(tx) => (Some(tx.l0), tx.snapshot),
            None => (None, None),
        };
        let engine = crate::api::impl_locy::LocyEngine {
            counters: std::sync::Arc::new(uni_store::QueryCounters::new()),
            statement_memory: Default::default(),
            db: &self.db,
            tx_l0_override: tx_l0.clone(),
            locy_l0: tx_l0,
            collect_derive: statement.is_none(),
            read_snapshot,
            cancel: self.cancel.for_execution(),
            // No per-call override on this path; the database
            // setting applies.
            max_memory: None,
            plugins: self.plugins.clone(),
            // A session-prepared program can derive left-out rules later; a
            // transaction's state cannot be held past the call.
            handle: statement.is_none().then(|| Arc::downgrade(&self.db)),
        };
        // The plugin context `LocyBuilder::run` / `Transaction::locy` run
        // under: the preparing session's registry resolved first, the
        // instance registry as the fallback, and the principal for procedure
        // capability gates.
        self.plugins
            .scope(engine.evaluate_compiled_with_config(compiled, &self.program_text, &config))
            .await
    }

    /// Re-compile if the schema has changed.
    fn ensure_compiled_fresh(&self) -> Result<()> {
        let current_version = self.db.schema.schema().schema_version;

        // Fast path: read lock only
        {
            let inner = self.inner.read().unwrap();
            if inner.schema_version == current_version {
                return Ok(());
            }
        }

        // Slow path: write lock with double-check
        let mut inner = self.inner.write().unwrap();
        if inner.schema_version == current_version {
            return Ok(());
        }

        (inner.compiled, inner.parameters) =
            compile_locy_with_registry(&self.program_text, &self.rule_registry, &self.plugins)?;
        inner.schema_version = current_version;
        Ok(())
    }
}

/// Parse and compile a Locy program using the given rule registry, also
/// returning every parameter its text references.
///
/// Shared between `PreparedLocy::new()` and `PreparedLocy::ensure_compiled_fresh()`.
fn compile_locy_with_registry(
    program: &str,
    rule_registry: &std::sync::RwLock<LocyRuleRegistry>,
    plugins: &uni_query::PluginContext,
) -> Result<(uni_locy::CompiledProgram, Vec<String>)> {
    let (ast, parameters) =
        uni_cypher::parse_locy_with_parameters(program).map_err(|e| UniError::Parse {
            message: format!("LocyParseError: {e}"),
            position: None,
            line: None,
            column: None,
            context: None,
        })?;

    let registry = rule_registry.read().unwrap();
    let external_names: Vec<String> = registry.rules.keys().cloned().collect();
    let modules = registry.modules.clone();
    drop(registry);
    let compiled = deep_stack::run(stack_for_locy(program), || {
        uni_locy::compile_with_oracles_and_config(
            &ast,
            &modules,
            &external_names,
            &uni_locy::LocyConfig {
                neural_predicates_preview: false,
                ..Default::default()
            },
            &|name: &str| plugins.locy_monotonicity(name),
            &|name: &str| plugins.locy_direction(name),
            &|name: &str| plugins.is_plugin_aggregate(name),
        )
    })
    .map_err(|e| UniError::Query {
        message: format!("LocyCompileError: {e}"),
        query: None,
    })?;
    Ok((compiled, parameters))
}

/// Fluent parameter builder for executing a [`PreparedLocy`].
pub struct PreparedLocyBinder<'a> {
    prepared: &'a PreparedLocy,
    params: HashMap<String, Value>,
}

impl<'a> PreparedLocyBinder<'a> {
    /// Bind a named parameter.
    pub fn param<K: Into<String>, V: Into<Value>>(mut self, key: K, value: V) -> Self {
        self.params.insert(key.into(), value.into());
        self
    }

    /// Execute with the bound parameters.
    pub async fn execute(self) -> Result<LocyResult> {
        self.prepared.execute_internal(self.params).await
    }
}
