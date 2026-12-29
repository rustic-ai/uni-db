// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Prepared statements for repeated query and Locy program execution.
//!
//! `PreparedQuery` caches the parsed AST and logical plan so that repeated
//! executions skip the parse and plan phases. `PreparedLocy` caches the
//! compiled program. Both transparently refresh if the schema changes.

use std::collections::HashMap;
use std::sync::Arc;

use crate::api::hooks::QueryType;
use crate::api::impl_locy::{
    LocyEngine, LocyRuleRegistry, map_compile_error, merge_registered_rules,
};
use crate::api::impl_query::{CancelScope, QueryOverrides};
use crate::api::locy_result::LocyResult;
use crate::api::statement::{CacheUse, StatementRun};
use crate::api::statement_hooks::{ProgramObservation, StatementObserver};
use crate::api::statement_stack::{stack_for, stack_for_locy};
use crate::api::tx_gate::{Statement, TxGate};
use crate::api::{PlanVersion, UniInner};
use uni_common::{Result, UniError, Value};
use uni_locy::LocyConfig;
use uni_query::QueryResult;
use uni_query::deep_stack::{self, DropOnStack};

// ── PreparedQuery ─────────────────────────────────────────────────

/// Interior state, and what it was made against.
struct PreparedQueryInner {
    ast: uni_query::CypherQuery,
    /// Planned under `env`, before the statement-level rewrites (applied per
    /// execution). A `SKIP`/`LIMIT` that reads a parameter or calls `rand()`
    /// is a `CountExpr::Param`, resolved for each execution.
    plan: uni_query::LogicalPlan,
    /// The environment the plan was built under, with deferred parameters.
    /// Each execution binds its parameters into a copy of it, so the
    /// executor, PROFILE and every subquery plan under the same settings.
    env: uni_query::PlannerEnv,
    version: PlanVersion,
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
/// Each execution reads the session's parameters as `$session.<key>`, with the
/// values set when it starts.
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
    cancel: CancelScope,
    /// The default query timeout of the session or transaction that
    /// prepared it (a session template's), for executions that set none.
    query_timeout: Option<std::time::Duration>,
    /// The preparing session's or transaction's plugin context: every
    /// execution is authorized for its principal and resolves plugins in its
    /// registries, as a live statement is.
    plugins: uni_query::PluginContext,
    /// Gives every execution the session's parameters and shows it to the hooks,
    /// as a live statement is.
    observer: StatementObserver,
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
        (plugins, observer): (uni_query::PluginContext, StatementObserver),
        cancel: CancelScope,
        query_timeout: Option<std::time::Duration>,
        replacement_scans: bool,
    ) -> Result<Self> {
        // Everything that walks the syntax tree, its drop on an error included.
        deep_stack::run(stack_for(cypher), || {
            let (ast, parameters) = parse_cypher_with_parameters(cypher)?;
            // Session-prepared queries must be read-only, mirroring `Session::query`
            // — including its procedure classification, so a registered write
            // procedure is refused here as it is there.
            check_session_read_only(&ast, cypher, &plugins)?;
            Self::build(
                db,
                cypher,
                (ast, parameters),
                None,
                (plugins, observer),
                (cancel, query_timeout),
                replacement_scans,
            )
        })
    }

    /// Create a transaction-bound prepared query (mutations allowed, routed to
    /// the transaction's private L0).
    pub(crate) async fn new_tx_bound(
        db: Arc<UniInner>,
        cypher: &str,
        gate: Arc<TxGate>,
        (plugins, observer): (uni_query::PluginContext, StatementObserver),
        cancel: CancelScope,
        query_timeout: Option<std::time::Duration>,
    ) -> Result<Self> {
        // As in `new`.
        deep_stack::run(stack_for(cypher), || {
            let parsed = parse_cypher_with_parameters(cypher)?;
            // A transaction's statements plan with replacement scans off, as its
            // other paths do.
            Self::build(
                db,
                cypher,
                parsed,
                Some(gate),
                (plugins, observer),
                (cancel, query_timeout),
                false,
            )
        })
    }

    /// Plan `ast` and assemble the prepared query.
    ///
    /// The caller runs it on the stack `cypher` needs: planning, the search for
    /// new types and the drop of `ast` all recurse as deep as the statement.
    fn build(
        db: Arc<UniInner>,
        cypher: &str,
        (ast, parameters): (uni_query::CypherQuery, Vec<String>),
        tx: Option<Arc<TxGate>>,
        (plugins, observer): (uni_query::PluginContext, StatementObserver),
        (cancel, query_timeout): (CancelScope, Option<std::time::Duration>),
        replacement_scans: bool,
    ) -> Result<Self> {
        let version = db.plan_version(&plugins);
        // Planned before the parameters exist: `LIMIT $k` stays a parameter
        // until execution instead of failing as "not a constant integer".
        let env = db.planner_env(uni_query::ParamBinding::Deferred, replacement_scans);
        // Planned under the caller's plugin context, as a live statement is.
        let limits = QueryOverrides::new(query_timeout, None).limits(&db.config, &cancel);
        let plan = plugins
            .sync_scope(|| limits.enter(|| env.planner().plan_statement(ast.clone())))
            .map_err(|e| crate::api::impl_query::into_query_error(e, cypher))?;
        // Planned again with the types it writes and reads back, all known now.
        let types = db.new_types_read_back(&ast, &env.schema);
        if !types.is_empty() {
            db.name_types(&types)
                .map_err(|e| crate::api::impl_query::into_query_error(e, cypher))?;
            return Self::build(
                db,
                cypher,
                (ast, parameters),
                tx,
                (plugins, observer),
                (cancel, query_timeout),
                replacement_scans,
            );
        }

        Ok(Self {
            db,
            query_text: cypher.to_string(),
            tx,
            plugins,
            observer,
            cancel,
            query_timeout,
            parameters,
            inner: std::sync::RwLock::new(DropOnStack::new(
                PreparedQueryInner {
                    ast,
                    plan,
                    env,
                    version,
                },
                stack_for(cypher),
            )),
        })
    }

    /// Execute the prepared query with the given parameters.
    ///
    /// If the schema or a plugin has changed since preparation, the query is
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
        // Each execution passes what a live statement does, in its order. The
        // statement is classified now, not when it was prepared: a procedure it
        // calls may have been declared again since, with a mode that needs
        // another verb.
        deep_stack::run(stack_for(&self.query_text), || {
            let inner = self.inner.read().unwrap();
            self.db
                .judge(self.plugins.clone())
                .statement(&self.query_text, &inner.ast)
        })?;
        let params = self.observer.bind_params(params)?;
        let observation = self
            .observer
            .start(&self.query_text, QueryType::Cypher, &params)?;
        let result = self
            .plugins
            .scope(self.execute_started(statement, params))
            .await;
        observation.finish(result)
    }

    /// Execute once the policies and the before hooks have passed: through the
    /// transaction when bound to one, else the cached read-only plan.
    async fn execute_started(
        &self,
        statement: Option<&Statement>,
        params: HashMap<String, Value>,
    ) -> Result<QueryResult> {
        crate::api::impl_query::check_parameters(&self.parameters, |name| {
            params.contains_key(name)
        })?;
        if let Some(statement) = statement {
            statement
                .gate()
                .lock_for_update(&self.query_text, &params)
                .await?;
        } else {
            let inner = self.inner.read().unwrap();
            check_session_read_only(&inner.ast, &self.query_text, &self.plugins)?;
        }
        let run = StatementRun {
            overrides: QueryOverrides::new(self.query_timeout, None),
            cancel: self.cancel.for_execution(),
            ..StatementRun::new(&self.query_text, params.into())
        };
        if let Some(statement) = statement {
            return self
                .db
                .run_text(StatementRun {
                    // After the row lock, which can re-pin the snapshot.
                    tx: Some(statement.view()),
                    plans: Some(CacheUse {
                        plans: &self.db.plan_cache,
                        metrics: None,
                    }),
                    ..run
                })
                .await;
        }
        let (plan, env) = self.fresh_plan(&run)?;
        self.db.run_plan(plan, env, run).await
    }

    /// The plan, made again if the schema or a plugin changed, with `run`'s parameters
    /// bound to its environment.
    fn fresh_plan(
        &self,
        run: &StatementRun<'_>,
    ) -> Result<(uni_query::LogicalPlan, uni_query::PlannerEnv)> {
        run.overrides
            .limits(&self.db.config, &run.cancel)
            .enter(|| {
                deep_stack::run(stack_for(&self.query_text), || {
                    self.ensure_plan_fresh()?;
                    let inner = self.inner.read().unwrap();
                    let params = uni_query::ParamBinding::bound(run.params.clone());
                    Ok((inner.plan.clone(), inner.env.with_params(params)))
                })
            })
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

    /// Re-plan the query if the schema or a plugin has changed.
    fn ensure_plan_fresh(&self) -> Result<()> {
        let current = self.db.plan_version(&self.plugins);

        // Fast path: read lock only
        {
            let inner = self.inner.read().unwrap();
            if inner.version == current {
                return Ok(());
            }
        }

        // Slow path: write lock with double-check
        let mut inner = self.inner.write().unwrap();
        if inner.version == current {
            return Ok(());
        }

        // A fresh environment over the new schema, keeping the settings the
        // statement was prepared with.
        let env = self.db.planner_env(
            uni_query::ParamBinding::Deferred,
            inner.env.replacement_scans,
        );
        inner.plan = env
            .planner()
            .plan_statement(inner.ast.clone())
            .map_err(|e| crate::api::impl_query::into_query_error(e, &self.query_text))?;
        inner.env = env;
        inner.version = current;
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

/// Interior state, and what it was made against.
struct PreparedLocyInner {
    compiled: uni_locy::CompiledProgram,
    /// Every parameter the program's text references, in order of first
    /// appearance.
    parameters: Vec<String>,
    version: PlanVersion,
}

/// A prepared Locy program with a cached compiled program.
///
/// Created via [`Session::prepare_locy()`](crate::api::session::Session::prepare_locy)
/// or [`Transaction::prepare_locy()`](crate::api::transaction::Transaction::prepare_locy).
/// The compiled program is cached and reused across executions. If the database
/// schema or a registered plugin changes, the program is recompiled.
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
/// Each execution reads the session's parameters as `$session.<key>`, with the
/// values set when it starts.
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
    /// The scope every execution runs under: that of the session or
    /// transaction that prepared it.
    cancel: CancelScope,
    /// The plugin context of the session or transaction that prepared the
    /// program: it is compiled against its registries, every execution runs
    /// under it and is authorized for its principal.
    plugins: uni_query::PluginContext,
    /// Gives every execution the session's parameters and shows it to the hooks,
    /// as a live program is.
    observer: StatementObserver,
    /// The default query timeout of the session or transaction that
    /// prepared it, the evaluation timeout when none is set.
    query_timeout: Option<std::time::Duration>,
    inner: std::sync::RwLock<DropOnStack<PreparedLocyInner>>,
}

impl PreparedLocy {
    /// Create a new prepared Locy program.
    pub(crate) fn new(
        db: Arc<UniInner>,
        rule_registry: Arc<std::sync::RwLock<LocyRuleRegistry>>,
        program: &str,
        caller: (uni_query::PluginContext, StatementObserver),
        cancel: CancelScope,
        query_timeout: Option<std::time::Duration>,
    ) -> Result<Self> {
        Self::build(
            db,
            rule_registry,
            program,
            None,
            caller,
            (cancel, query_timeout),
        )
    }

    /// Create a Locy program prepared in a transaction: every execution
    /// reads and writes through `gate` and runs under `cancel`.
    pub(crate) fn new_tx_bound(
        db: Arc<UniInner>,
        rule_registry: Arc<std::sync::RwLock<LocyRuleRegistry>>,
        program: &str,
        gate: Arc<TxGate>,
        caller: (uni_query::PluginContext, StatementObserver),
        cancel: CancelScope,
        query_timeout: Option<std::time::Duration>,
    ) -> Result<Self> {
        Self::build(
            db,
            rule_registry,
            program,
            Some(gate),
            caller,
            (cancel, query_timeout),
        )
    }

    fn build(
        db: Arc<UniInner>,
        rule_registry: Arc<std::sync::RwLock<LocyRuleRegistry>>,
        program: &str,
        tx: Option<Arc<TxGate>>,
        (plugins, observer): (uni_query::PluginContext, StatementObserver),
        (cancel, query_timeout): (CancelScope, Option<std::time::Duration>),
    ) -> Result<Self> {
        // Read before compiling, so a change made meanwhile compiles it again.
        let version = db.plan_version(&plugins);
        let (compiled, parameters) = compile_locy_with_registry(program, &rule_registry, &plugins)?;

        Ok(Self {
            db,
            rule_registry,
            program_text: program.to_string(),
            tx,
            cancel,
            plugins,
            observer,
            query_timeout,
            inner: std::sync::RwLock::new(DropOnStack::new(
                PreparedLocyInner {
                    compiled,
                    parameters,
                    version,
                },
                stack_for_locy(program),
            )),
        })
    }

    /// Execute the prepared Locy program with the given parameters.
    ///
    /// Uses the cached compiled program. If the schema or a plugin has changed
    /// since preparation, the program is recompiled before execution.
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
        let params = self.observer.bind_params(params)?;
        let observation = ProgramObservation::new(self.observer.clone());
        let result = self
            .plugins
            .scope(self.evaluate(statement, params.clone(), &observation))
            .await;
        observation.finish(&self.program_text, &params, result)
    }

    /// Evaluate the compiled program; `observation` is told once a policy has
    /// allowed it.
    async fn evaluate(
        &self,
        statement: Option<&Statement>,
        params: HashMap<String, Value>,
        observation: &ProgramObservation,
    ) -> Result<LocyResult> {
        // A copy recurses as deep as the program and the rules merged into it.
        let registered = self.rule_registry.read().unwrap().stack();
        let stack = stack_for_locy(&self.program_text).max(registered);
        let compiled = deep_stack::run(stack, || {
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
            Ok::<_, UniError>(compiled)
        })?;

        // Build config with params and session-level semantics
        let config = LocyConfig {
            params,
            timeout: self.query_timeout,
            ..LocyConfig::default()
        };

        let cancel = self.cancel.for_execution();
        let plugins = self.plugins.clone();
        let engine = match statement.map(Statement::view) {
            // As `tx.locy`: under the transaction's current snapshot, which is
            // pinned at its first read and released when it ends.
            Some(tx) => {
                LocyEngine::in_transaction(&self.db, tx, &self.rule_registry, cancel, plugins)
            }
            None => LocyEngine::on_session(&self.db, &self.rule_registry, cancel, plugins),
        };
        engine
            .observed_by(observation)
            .evaluate_compiled_with_config(compiled, &self.program_text, &config)
            .await
    }

    /// Re-compile if the schema or a plugin has changed.
    ///
    /// The caller runs it on the stack the program needs, to drop the old one.
    fn ensure_compiled_fresh(&self) -> Result<()> {
        let current = self.db.plan_version(&self.plugins);

        // Fast path: read lock only
        {
            let inner = self.inner.read().unwrap();
            if inner.version == current {
                return Ok(());
            }
        }

        // Slow path: write lock with double-check
        let mut inner = self.inner.write().unwrap();
        if inner.version == current {
            return Ok(());
        }

        (inner.compiled, inner.parameters) =
            compile_locy_with_registry(&self.program_text, &self.rule_registry, &self.plugins)?;
        inner.version = current;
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
    // To parse, compile and drop the syntax tree.
    deep_stack::run(stack_for_locy(program), || {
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
        let compiled = uni_locy::compile_with_oracles_and_config(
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
        .map_err(|e| UniError::Query {
            message: format!("LocyCompileError: {e}"),
            query: None,
        })?;
        Ok((compiled, parameters))
    })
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
