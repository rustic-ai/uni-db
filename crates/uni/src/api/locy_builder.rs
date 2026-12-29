// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use std::collections::HashMap;

use tokio_util::sync::CancellationToken;
use uni_common::{Result, Value};
use uni_locy::LocyConfig;
use uni_query::deep_stack::DropOnStack;

use crate::api::impl_locy::LocyEngine;
use crate::api::locy_result::{LocyExplainOutput, LocyProfileOutput, LocyResult};
use crate::api::statement_hooks::{ProgramObservation, StatementObserver};
use crate::api::statement_stack::stack_for_locy;

use crate::api::hooks::QueryType;
use crate::api::session::Session;
use crate::api::transaction::Transaction;

/// The individual Locy builder setters, kept apart from the [`LocyConfig`]
/// so that `with_config` cannot replace them: whichever is called first, an
/// explicit `.timeout(..)`, `.allow_partial(..)` or `.max_iterations(..)` is
/// applied on top of the config.
#[derive(Clone, Copy, Debug, Default)]
struct LocySetters {
    timeout: Option<std::time::Duration>,
    allow_partial: Option<bool>,
    max_iterations: Option<usize>,
}

impl LocySetters {
    /// `config` with the setters applied; `default_timeout` (a session's or
    /// transaction's default query timeout) fills a timeout neither the
    /// config nor a setter gave.
    fn applied(
        &self,
        config: &LocyConfig,
        default_timeout: Option<std::time::Duration>,
    ) -> LocyConfig {
        let mut config = config.clone();
        if let Some(t) = self.timeout {
            config.timeout = Some(t);
        }
        if config.timeout.is_none() {
            config.timeout = default_timeout;
        }
        if let Some(allow) = self.allow_partial {
            config.allow_partial = allow;
        }
        if let Some(n) = self.max_iterations {
            config.max_iterations = n;
        }
        config
    }
}

/// Builder for constructing and evaluating Locy programs via `LocyEngine` (UniInner-level).
///
/// Used by `LocyEngine::evaluate_with()` when only a `&UniInner` is available.
#[must_use = "InnerLocyBuilder does nothing until .run() is called"]
pub struct InnerLocyBuilder<'a> {
    db: &'a crate::api::UniInner,
    program: String,
    config: LocyConfig,
    setters: LocySetters,
}

impl<'a> InnerLocyBuilder<'a> {
    pub(crate) fn new(db: &'a crate::api::UniInner, program: &str) -> Self {
        Self {
            db,
            program: program.to_string(),
            config: LocyConfig::default(),
            setters: LocySetters::default(),
        }
    }

    /// Bind a single parameter.  The name should not include the `$` prefix.
    ///
    /// Parameters bound here resolve `$name` references in the program and are
    /// forwarded by [`Self::run`] exactly like the positional `params` argument
    /// of `session.locy(program, params)` / `tx.locy(...)`. The builder does
    /// **not** pick up params implicitly: if a program references `$seed`, you
    /// must call `.param("seed", …)` (or `.params(…)`) on the builder —
    /// otherwise evaluation fails with `Unresolved parameter: $seed`.
    ///
    /// Note that a `$param` binding is distinct from a `LocyConfig` field: e.g.
    /// `$seed` (a query parameter) is unrelated to any `seed` set via
    /// `.with_config(...)`; setting the latter does not bind the former.
    pub fn param(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.config.params.insert(name.into(), value.into());
        self
    }

    /// Bind multiple parameters from an iterator. See [`Self::param`] for how
    /// bindings resolve `$name` references and are forwarded by [`Self::run`].
    pub fn params<'p>(mut self, params: impl IntoIterator<Item = (&'p str, Value)>) -> Self {
        for (k, v) in params {
            self.config.params.insert(k.to_string(), v);
        }
        self
    }

    /// Bind parameters from a `HashMap`.
    pub fn params_map(mut self, params: HashMap<String, Value>) -> Self {
        self.config.params.extend(params);
        self
    }

    /// Override the evaluation timeout.
    pub fn timeout(mut self, duration: std::time::Duration) -> Self {
        self.setters.timeout = Some(duration);
        self
    }

    /// Opt into best-effort semantics: return the partial [`LocyResult`] (with
    /// its `incomplete` diagnostics) instead of erroring when the evaluation
    /// exceeds its `timeout` or `max_iterations`.
    ///
    /// Off by default — an over-budget evaluation otherwise returns
    /// [`UniError::LocyIncomplete`]. Partial results may be unsound for
    /// complement (`IS NOT`) rules; inspect `LocyResult::incomplete`.
    ///
    /// [`UniError::LocyIncomplete`]: uni_common::UniError::LocyIncomplete
    pub fn allow_partial(mut self, allow: bool) -> Self {
        self.setters.allow_partial = Some(allow);
        self
    }

    /// Override the maximum fixpoint iteration count.
    pub fn max_iterations(mut self, n: usize) -> Self {
        self.setters.max_iterations = Some(n);
        self
    }

    /// Apply a fully configured [`LocyConfig`].
    ///
    /// The individual setters (`timeout`, `allow_partial`,
    /// `max_iterations`) win over the config's fields whichever is called
    /// first; parameters already bound are kept. A config applied after
    /// `.timeout(..)` used to replace it.
    pub fn with_config(mut self, mut config: LocyConfig) -> Self {
        config.params.extend(self.config.params);
        self.config = config;
        self
    }

    /// Evaluate the program and return the full [`LocyResult`].
    pub async fn run(self) -> Result<LocyResult> {
        let config = self.setters.applied(&self.config, None);
        // This entry point has no session or transaction to inherit a scope or
        // plugins from: the program is authorized as the anonymous principal
        // and resolves plugins in the instance registry alone. Without a handle
        // on the database `Auto` evaluates in full.
        let engine = LocyEngine::new(
            self.db,
            &self.db.locy_rule_registry,
            crate::api::impl_query::CancelScope::default(),
            uni_query::PluginContext {
                instance: Some(std::sync::Arc::clone(&self.db.plugin_registry)),
                ..Default::default()
            },
        );
        let registry = std::sync::Arc::clone(&self.db.plugin_registry);
        let observation = ProgramObservation::new(StatementObserver::without_session(registry));
        let result = engine
            .observed_by(&observation)
            .evaluate_with_config(&self.program, &config)
            .await;
        observation.finish(&self.program, &config.params, result)
    }
}

/// Builder for constructing and evaluating Locy programs (Session-level).
///
/// Uses the session's rule registry for compilation and evaluation.
#[must_use = "LocyBuilder does nothing until .run() is called"]
pub struct LocyBuilder<'a> {
    session: &'a Session,
    program: String,
    config: LocyConfig,
    setters: LocySetters,
    cancellation_token: Option<CancellationToken>,
    max_memory: Option<usize>,
}

impl<'a> LocyBuilder<'a> {
    pub(crate) fn new(session: &'a Session, program: &str) -> Self {
        Self {
            session,
            program: program.to_string(),
            config: LocyConfig::default(),
            setters: LocySetters::default(),
            cancellation_token: None,
            max_memory: None,
        }
    }

    /// Bind a single parameter.
    pub fn param(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.config.params.insert(name.into(), value.into());
        self
    }

    /// Bind multiple parameters from an iterator.
    pub fn params<'p>(mut self, params: impl IntoIterator<Item = (&'p str, Value)>) -> Self {
        for (k, v) in params {
            self.config.params.insert(k.to_string(), v);
        }
        self
    }

    /// Bind parameters from a `HashMap`.
    pub fn params_map(mut self, params: HashMap<String, Value>) -> Self {
        self.config.params.extend(params);
        self
    }

    /// Override the evaluation timeout.
    pub fn timeout(mut self, duration: std::time::Duration) -> Self {
        self.setters.timeout = Some(duration);
        self
    }

    /// Opt into best-effort semantics: return the partial [`LocyResult`] (with
    /// its `incomplete` diagnostics) instead of erroring when the evaluation
    /// exceeds its `timeout` or `max_iterations`.
    ///
    /// Off by default — an over-budget evaluation otherwise returns
    /// [`UniError::LocyIncomplete`]. Partial results may be unsound for
    /// complement (`IS NOT`) rules; inspect `LocyResult::incomplete`.
    ///
    /// [`UniError::LocyIncomplete`]: uni_common::UniError::LocyIncomplete
    pub fn allow_partial(mut self, allow: bool) -> Self {
        self.setters.allow_partial = Some(allow);
        self
    }

    /// Override the maximum fixpoint iteration count.
    pub fn max_iterations(mut self, n: usize) -> Self {
        self.setters.max_iterations = Some(n);
        self
    }

    /// Attach a cancellation token for cooperative query cancellation.
    pub fn cancellation_token(mut self, token: CancellationToken) -> Self {
        self.cancellation_token = Some(token);
        self
    }

    /// Cap the memory this evaluation may use, in bytes.
    ///
    /// Parity with `query_with(..).max_memory(..)`. Locy has always been bounded
    /// by the database-level `max_query_memory` — it runs through the same
    /// DataFusion planner — but there was no way to set a bound for one program
    /// (issue #284).
    pub fn max_memory(mut self, bytes: usize) -> Self {
        self.max_memory = Some(bytes);
        self
    }

    /// Apply a fully configured [`LocyConfig`].
    ///
    /// The individual setters (`timeout`, `allow_partial`,
    /// `max_iterations`) win over the config's fields whichever is called
    /// first; parameters already bound are kept. A config applied after
    /// `.timeout(..)` used to replace it.
    pub fn with_config(mut self, mut config: LocyConfig) -> Self {
        config.params.extend(self.config.params);
        self.config = config;
        self
    }

    /// The builder's config with the session's parameters merged in.
    ///
    /// As for Cypher, session parameters are visible as `$session.<key>`,
    /// and a `session` parameter bound on this builder takes precedence key by
    /// key.
    ///
    /// # Errors
    ///
    /// `UniError::InvalidArgument` for a `session` parameter that hides them.
    fn config_with_session_params(&self) -> Result<LocyConfig> {
        // The session's default query timeout (a template's) applies when
        // neither the config nor `.timeout(..)` set one.
        let mut config = self
            .setters
            .applied(&self.config, self.session.query_timeout);
        config.params = self
            .session
            .observer()
            .bind_params(std::mem::take(&mut config.params))?;
        Ok(config)
    }

    /// Evaluate the program and return the full [`LocyResult`].
    pub async fn run(self) -> Result<LocyResult> {
        let config = self.config_with_session_params()?;
        let observation = ProgramObservation::new(self.session.observer());
        let engine = self.engine().observed_by(&observation);
        // The session's plugin context, as a Cypher statement on this session
        // has it: installed as the task-locals the executor's resolvers, the
        // in-memory Locy dispatch and the Locy gates read.
        let result = engine
            .plugins
            .scope(engine.evaluate_with_config(&self.program, &config))
            .await;
        observation.finish(&self.program, &config.params, result)
    }

    /// The engine this program runs on: the session's rules and plugins, and
    /// this builder's limits.
    fn engine(&self) -> LocyEngine<'_> {
        LocyEngine {
            max_memory: self.max_memory,
            ..LocyEngine::on_session(
                &self.session.db,
                self.session.rule_registry(),
                self.session
                    .cancel_scope(self.cancellation_token.clone(), QueryType::Locy),
                self.session.plugin_context(),
            )
        }
    }

    /// Explain the program without executing it.
    ///
    /// Compiles the program and returns plan introspection data (strata,
    /// rule names, recursion info, compiler warnings).
    pub fn explain(self) -> Result<LocyExplainOutput> {
        let config = self.config_with_session_params()?;
        let observation = ProgramObservation::new(self.session.observer());
        let explained = self.explain_observed(&config, &observation);
        observation.finish(&self.program, &config.params, explained)
    }

    fn explain_observed(
        &self,
        config: &LocyConfig,
        observation: &ProgramObservation,
    ) -> Result<LocyExplainOutput> {
        let compiled = DropOnStack::new(
            self.session
                .compile_locy_with_config(&self.program, config)?,
            stack_for_locy(&self.program),
        );
        // Under the verbs of what the program does, as a Cypher `EXPLAIN` is.
        let allowed = crate::api::locy_authz::authorize_locy_program(
            self.session.db(),
            &self.session.plugin_context(),
            &self.program,
            &compiled,
        );
        observation.begin(&self.program, &config.params, allowed)?;
        Ok(LocyExplainOutput::from_compiled(&compiled))
    }

    /// Evaluate the program and return the result plus a structured execution
    /// profile (per-stratum / per-rule / per-iteration timing, fact deltas, and
    /// per-operator metrics). The Locy analog of Cypher's `query.profile()`.
    pub async fn profile(self) -> Result<(LocyResult, LocyProfileOutput)> {
        let config = self.config_with_session_params()?;
        let observation = ProgramObservation::new(self.session.observer());
        let engine = self.engine().observed_by(&observation);
        // The same plugin context `run` uses: profiling executes the program,
        // so a procedure it calls must see the session's principal and plugins.
        let result = engine
            .plugins
            .scope(profile_on(&engine, &self.program, &config))
            .await;
        observation.finish(&self.program, &config.params, result)
    }
}

/// Evaluates `program` on `engine`, with its plan and execution profile.
async fn profile_on(
    engine: &LocyEngine<'_>,
    program: &str,
    config: &LocyConfig,
) -> Result<(LocyResult, LocyProfileOutput)> {
    let compiled = DropOnStack::new(
        engine.compile_only_with_config(program, config)?,
        stack_for_locy(program),
    );
    let explain = LocyExplainOutput::from_compiled(&compiled);
    drop(compiled);
    let capture = std::sync::Arc::new(std::sync::Mutex::new(None));
    let result = engine
        .evaluate_with_config_capturing(program, config, Some(&capture))
        .await?;
    let profile = capture
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take()
        .unwrap_or_default();
    Ok((result, LocyProfileOutput::new(explain, profile)))
}

/// Builder for constructing and evaluating Locy programs (Transaction-level).
///
/// Uses the transaction's private L0 buffer so the Locy engine sees uncommitted
/// writes. DERIVE commands auto-apply to the private L0.
#[must_use = "TxLocyBuilder does nothing until .run() is called"]
pub struct TxLocyBuilder<'a> {
    tx: &'a Transaction,
    program: String,
    config: LocyConfig,
    setters: LocySetters,
    cancellation_token: Option<CancellationToken>,
    max_memory: Option<usize>,
}

impl<'a> TxLocyBuilder<'a> {
    pub(crate) fn new(tx: &'a Transaction, program: &str) -> Self {
        Self {
            tx,
            program: program.to_string(),
            config: LocyConfig::default(),
            setters: LocySetters::default(),
            cancellation_token: None,
            max_memory: None,
        }
    }

    /// Bind a single parameter.
    pub fn param(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.config.params.insert(name.into(), value.into());
        self
    }

    /// Bind multiple parameters from an iterator.
    pub fn params<'p>(mut self, params: impl IntoIterator<Item = (&'p str, Value)>) -> Self {
        for (k, v) in params {
            self.config.params.insert(k.to_string(), v);
        }
        self
    }

    /// Bind parameters from a `HashMap`.
    pub fn params_map(mut self, params: HashMap<String, Value>) -> Self {
        self.config.params.extend(params);
        self
    }

    /// Override the evaluation timeout.
    pub fn timeout(mut self, duration: std::time::Duration) -> Self {
        self.setters.timeout = Some(duration);
        self
    }

    /// Opt into best-effort semantics: return the partial [`LocyResult`] (with
    /// its `incomplete` diagnostics) instead of erroring when the evaluation
    /// exceeds its `timeout` or `max_iterations`.
    ///
    /// Off by default — an over-budget evaluation otherwise returns
    /// [`UniError::LocyIncomplete`]. Partial results may be unsound for
    /// complement (`IS NOT`) rules; inspect `LocyResult::incomplete`.
    ///
    /// [`UniError::LocyIncomplete`]: uni_common::UniError::LocyIncomplete
    pub fn allow_partial(mut self, allow: bool) -> Self {
        self.setters.allow_partial = Some(allow);
        self
    }

    /// Override the maximum fixpoint iteration count.
    pub fn max_iterations(mut self, n: usize) -> Self {
        self.setters.max_iterations = Some(n);
        self
    }

    /// Attach a cancellation token for cooperative query cancellation.
    pub fn cancellation_token(mut self, token: CancellationToken) -> Self {
        self.cancellation_token = Some(token);
        self
    }

    /// Cap the memory this evaluation may use, in bytes.
    ///
    /// Parity with `query_with(..).max_memory(..)`. Locy has always been bounded
    /// by the database-level `max_query_memory` — it runs through the same
    /// DataFusion planner — but there was no way to set a bound for one program
    /// (issue #284).
    pub fn max_memory(mut self, bytes: usize) -> Self {
        self.max_memory = Some(bytes);
        self
    }

    /// Apply a fully configured [`LocyConfig`].
    ///
    /// The individual setters (`timeout`, `allow_partial`,
    /// `max_iterations`) win over the config's fields whichever is called
    /// first; parameters already bound are kept. A config applied after
    /// `.timeout(..)` used to replace it.
    pub fn with_config(mut self, mut config: LocyConfig) -> Self {
        config.params.extend(self.config.params);
        self.config = config;
        self
    }

    /// Evaluate the program and return the full [`LocyResult`].
    pub async fn run(self) -> Result<LocyResult> {
        self.tx
            .gate
            .run_program(self.tx.with_plugin_scope(async {
                let config = self.config_with_session_params()?;
                let observation = ProgramObservation::new(self.tx.observer.clone());
                let engine = self.engine().observed_by(&observation);
                let result = engine.evaluate_with_config(&self.program, &config).await;
                observation.finish(&self.program, &config.params, result)
            }))
            .await
    }

    /// The builder's config with the parameters of the transaction's session,
    /// as [`LocyBuilder`] merges them.
    ///
    /// # Errors
    ///
    /// `UniError::InvalidArgument` for a `session` parameter that hides them.
    fn config_with_session_params(&self) -> Result<LocyConfig> {
        let mut config = self.setters.applied(&self.config, self.tx.query_timeout);
        config.params = self
            .tx
            .observer
            .bind_params(std::mem::take(&mut config.params))?;
        Ok(config)
    }

    /// The engine this program runs on: the transaction's view, rules and
    /// plugins, and this builder's limits.
    fn engine(&self) -> LocyEngine<'_> {
        LocyEngine {
            max_memory: self.max_memory,
            ..LocyEngine::in_transaction(
                &self.tx.db,
                self.tx.view(),
                &self.tx.rule_registry,
                self.tx
                    .cancel_scope(self.cancellation_token.clone(), QueryType::Locy),
                self.tx.plugins.clone(),
            )
        }
    }

    /// Evaluate the program and return the result plus a structured execution
    /// profile. Transaction-level analog of [`LocyBuilder::profile`].
    pub async fn profile(self) -> Result<(LocyResult, LocyProfileOutput)> {
        self.tx
            .gate
            .run_program(self.tx.with_plugin_scope(async {
                let config = self.config_with_session_params()?;
                let observation = ProgramObservation::new(self.tx.observer.clone());
                let engine = self.engine().observed_by(&observation);
                let result = profile_on(&engine, &self.program, &config).await;
                observation.finish(&self.program, &config.params, result)
            }))
            .await
    }
}
