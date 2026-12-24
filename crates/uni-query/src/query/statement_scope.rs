// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a statement runs under that belongs to the running thread or task.
//!
//! Most of a statement's context travels in its
//! [`GraphExecutionContext`]: parameters, deadline, cancellation, counters,
//! memory pool, statement clock and interned values. Four things are found
//! through the thread or task instead: the plugin registries and principal
//! ([`PluginContext`]), the CRDT read mode ([`uni_crdt::read_mode`]), the limits
//! the expression evaluators ask for ([`uni_common::statement_limits`]) and the
//! room on the stack ([`deep_stack`]). Work moved to another thread or task
//! loses them, and each fails in its own way: a call is judged as the anonymous
//! principal's, a CRDT is refused that the database is configured to read, a
//! `range()` is held to the default limit and no deadline, a deep plan
//! overflows.
//!
//! [`StatementScope`] is the one place that carries them. Threads are started
//! with [`StatementScope::on_thread`]; a plan handed to tasks of DataFusion's
//! goes under [`DeepStackExec`](crate::query::df_graph::deep_stack_exec). The
//! `statement-thread` rule of `scripts/ci/check_source_patterns.py` refuses a
//! bare spawn. Whatever else becomes thread- or task-local belongs here too.
//!
//! The `=~` runtime is not among them: it is installed around each evaluation
//! of the operator, on the thread that evaluates it.

// Rust guideline compliant

use std::sync::Arc;

use uni_common::CrdtDecodeMode;
use uni_common::statement_limits::StatementLimits;

use crate::PluginContext;
use crate::query::deep_stack;
use crate::query::df_graph::GraphExecutionContext;

/// See the [module documentation](self).
#[derive(Clone, Debug)]
pub(crate) struct StatementScope {
    plugins: PluginContext,
    crdt_mode: CrdtDecodeMode,
    limits: Option<Arc<StatementLimits>>,
    /// Bytes of stack the statement needs; 0 if an ordinary one will do.
    stack: usize,
}

impl StatementScope {
    /// The scope of the statement `graph_ctx` belongs to, with the stack the
    /// caller runs on.
    pub(crate) fn of(graph_ctx: &GraphExecutionContext) -> Self {
        Self {
            plugins: graph_ctx.plugin_context().clone(),
            crdt_mode: graph_ctx.storage().config.crdt_decode_mode,
            limits: graph_ctx.statement_limits(),
            stack: deep_stack::needed(),
        }
    }

    /// Whether another thread's own stack and CRDT read mode would do, with no
    /// limits to ask for.
    pub(crate) fn is_default(&self) -> bool {
        self.stack == 0 && self.limits.is_none() && self.crdt_mode == CrdtDecodeMode::default()
    }

    /// Bytes of stack the statement needs; 0 if an ordinary one will do.
    pub(crate) fn stack(&self) -> usize {
        self.stack
    }

    /// Runs `f`, on whatever thread this is, as part of the statement.
    pub(crate) fn enter<R>(&self, f: impl FnOnce() -> R) -> R {
        deep_stack::run(self.stack, || {
            uni_crdt::with_read_mode(self.crdt_mode, || match &self.limits {
                Some(limits) => limits.enter(|| self.plugins.sync_scope(f)),
                None => self.plugins.sync_scope(f),
            })
        })
    }

    /// Runs `f` as part of the statement on a thread of its own, and waits.
    ///
    /// For blocking on async work from inside an operator's poll, where the
    /// calling thread already runs a runtime.
    ///
    /// # Errors
    ///
    /// The panic of `f`.
    pub(crate) fn on_thread<R: Send>(
        &self,
        f: impl FnOnce() -> R + Send,
    ) -> std::thread::Result<R> {
        std::thread::scope(|threads| threads.spawn(|| self.enter(f)).join())
    }
}
