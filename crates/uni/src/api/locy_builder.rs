// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use std::collections::HashMap;

use tokio_util::sync::CancellationToken;
use uni_common::{Result, Value};
use uni_locy::LocyConfig;

use crate::api::locy_result::LocyResult;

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
        let engine = crate::api::impl_locy::LocyEngine {
            counters: std::sync::Arc::new(uni_store::QueryCounters::new()),
            statement_memory: Default::default(),
            db: self.db,
            tx_l0_override: None,
            locy_l0: None,
            collect_derive: true,
            read_snapshot: None,
            // `InnerLocyBuilder` is the internal `&UniInner` entry point; it has
            // no session or transaction to inherit a scope from and exposes no
            // token setter.
            cancel: crate::api::impl_query::CancelScope::default(),
            max_memory: None,
            // Nor a principal (it is authorized as the anonymous one) or a
            // session registry: the instance registry alone.
            plugins: uni_query::PluginContext {
                instance: Some(std::sync::Arc::clone(&self.db.plugin_registry)),
                ..Default::default()
            },
            // No handle either: `Auto` evaluates in full here.
            handle: None,
        };
        let config = self.setters.applied(&self.config, None);
        engine.evaluate_with_config(&self.program, &config).await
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
    fn config_with_session_params(&self) -> LocyConfig {
        // The session's default query timeout (a template's) applies when
        // neither the config nor `.timeout(..)` set one.
        let mut config = self
            .setters
            .applied(&self.config, self.session.query_timeout);
        config.params = self
            .session
            .merge_params(std::mem::take(&mut config.params));
        config
    }

    /// Evaluate the program and return the full [`LocyResult`].
    pub async fn run(self) -> Result<LocyResult> {
        let config = self.config_with_session_params();
        // The session's plugin context, as a Cypher statement on this session
        // has it: the program is compiled against it, and it is installed as
        // the task-locals the executor's resolvers, the in-memory Locy
        // dispatch and the Locy gates read.
        let plugins = self.session.plugin_context();
        plugins
            .scope(crate::api::impl_locy::evaluate_with_db_and_config(
                &self.session.db,
                &self.program,
                &config,
                self.session.rule_registry(),
                self.session.cancel_scope(self.cancellation_token.clone()),
                self.max_memory,
                plugins.clone(),
            ))
            .await
    }

    /// Explain the program without executing it.
    ///
    /// Compiles the program and returns plan introspection data (strata,
    /// rule names, recursion info, compiler warnings).
    pub fn explain(self) -> Result<crate::api::locy_result::LocyExplainOutput> {
        let config = self.config_with_session_params();
        let compiled = self
            .session
            .compile_locy_with_config(&self.program, &config)?;
        // Under the verbs of what the program does, as a Cypher `EXPLAIN` is.
        crate::api::locy_authz::authorize_locy_program(
            self.session.db(),
            &self.session.plugin_context(),
            &self.program,
            &compiled,
        )?;
        Ok(crate::api::locy_result::LocyExplainOutput::from_compiled(
            &compiled,
        ))
    }

    /// Evaluate the program and return the result plus a structured execution
    /// profile (per-stratum / per-rule / per-iteration timing, fact deltas, and
    /// per-operator metrics). The Locy analog of Cypher's `query.profile()`.
    pub async fn profile(self) -> Result<(LocyResult, crate::api::locy_result::LocyProfileOutput)> {
        let config = self.config_with_session_params();
        let explain = crate::api::locy_result::LocyExplainOutput::from_compiled(
            &self
                .session
                .compile_locy_with_config(&self.program, &config)?,
        );
        let capture = std::sync::Arc::new(std::sync::Mutex::new(None));
        // The same plugin context `run` uses: profiling executes the program,
        // so a procedure it calls must see the session's principal and plugins.
        let plugins = self.session.plugin_context();
        let result = plugins
            .scope(
                crate::api::impl_locy::evaluate_with_db_and_config_capturing(
                    &self.session.db,
                    &self.program,
                    &config,
                    self.session.rule_registry(),
                    Some(&capture),
                    self.session.cancel_scope(self.cancellation_token.clone()),
                    self.max_memory,
                    plugins.clone(),
                ),
            )
            .await?;
        let profile = capture
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .unwrap_or_default();
        Ok((
            result,
            crate::api::locy_result::LocyProfileOutput::new(explain, profile),
        ))
    }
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
        let engine = crate::api::impl_locy::LocyEngine {
            counters: std::sync::Arc::new(uni_store::QueryCounters::new()),
            statement_memory: Default::default(),
            db: &self.tx.db,
            tx_l0_override: Some(self.tx.tx_l0.clone()),
            locy_l0: Some(self.tx.tx_l0.clone()),
            collect_derive: false,
            read_snapshot: self.tx.read_snapshot(),
            cancel: self.tx.cancel_scope(self.cancellation_token.clone()),
            max_memory: self.max_memory,
            plugins: self.tx.plugins.clone(),
            // A transaction's state cannot be held past the call.
            handle: None,
        };
        let config = self.setters.applied(&self.config, self.tx.query_timeout);
        let run = engine.evaluate_with_config(&self.program, &config);
        self.tx
            .gate
            .run_program(self.tx.with_plugin_scope(run))
            .await
    }

    /// Evaluate the program and return the result plus a structured execution
    /// profile. Transaction-level analog of [`LocyBuilder::profile`].
    pub async fn profile(self) -> Result<(LocyResult, crate::api::locy_result::LocyProfileOutput)> {
        let engine = crate::api::impl_locy::LocyEngine {
            counters: std::sync::Arc::new(uni_store::QueryCounters::new()),
            statement_memory: Default::default(),
            db: &self.tx.db,
            tx_l0_override: Some(self.tx.tx_l0.clone()),
            locy_l0: Some(self.tx.tx_l0.clone()),
            collect_derive: false,
            read_snapshot: self.tx.read_snapshot(),
            cancel: self.tx.cancel_scope(self.cancellation_token.clone()),
            max_memory: self.max_memory,
            plugins: self.tx.plugins.clone(),
            // A transaction's state cannot be held past the call.
            handle: None,
        };
        let capture = std::sync::Arc::new(std::sync::Mutex::new(None));
        let config = self.setters.applied(&self.config, self.tx.query_timeout);
        let (explain, result) = self
            .tx
            .gate
            .run_program(self.tx.with_plugin_scope(async {
                let explain = crate::api::locy_result::LocyExplainOutput::from_compiled(
                    &engine.compile_only(&self.program)?,
                );
                let result = engine
                    .evaluate_with_config_capturing(&self.program, &config, Some(&capture))
                    .await?;
                Ok((explain, result))
            }))
            .await?;
        let profile = capture
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .unwrap_or_default();
        Ok((
            result,
            crate::api::locy_result::LocyProfileOutput::new(explain, profile),
        ))
    }
}
