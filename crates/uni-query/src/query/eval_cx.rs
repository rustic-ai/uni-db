// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What an expression may read besides its row.

// Rust guideline compliant

use chrono::{DateTime, Utc};
use uni_common::{Params, statement_limits};

use crate::PluginContext;

/// The statement an expression is evaluated for: its parameters, its clock, and
/// the plugin registries and principal its calls resolve with.
///
/// Made once per statement and handed on, by a clone, to everything that runs on
/// its behalf: sub-plans, procedures, Locy rules and triggers. A clone copies
/// pointers.
///
/// The clock is one instant for the whole statement, as openCypher asks of
/// `datetime()` and the other constructors of the current time. A statement that
/// runs inside another takes the outer one's.
///
/// # Examples
///
/// ```
/// use uni_common::{Params, Value};
/// use uni_query::{EvalCx, PluginContext};
///
/// let params: Params = [("x".to_owned(), Value::Int(1))].into();
/// let cx = EvalCx::new(params, PluginContext::default());
/// assert_eq!(cx.params().get("x"), Some(&Value::Int(1)));
/// assert_eq!(cx.clone().statement_time(), cx.statement_time());
/// ```
#[derive(Clone, Debug)]
pub struct EvalCx {
    params: Params,
    statement_time: DateTime<Utc>,
    plugins: PluginContext,
}

impl EvalCx {
    /// The context of a statement that starts now, or of one the statement on
    /// this thread runs.
    #[must_use]
    pub fn new(params: Params, plugins: PluginContext) -> Self {
        Self {
            params,
            statement_time: statement_limits::statement_time(),
            plugins,
        }
    }

    /// This context with other parameters, for a sub-plan.
    #[must_use]
    pub fn with_params(&self, params: Params) -> Self {
        Self {
            params,
            ..self.clone()
        }
    }

    /// The statement's parameters.
    #[must_use]
    pub fn params(&self) -> &Params {
        &self.params
    }

    /// The instant the statement started at.
    ///
    /// Whoever runs the statement installs it for the evaluators, with
    /// [`StatementLimits::with_statement_time`].
    ///
    /// [`StatementLimits::with_statement_time`]:
    ///     uni_common::statement_limits::StatementLimits::with_statement_time
    #[must_use]
    pub fn statement_time(&self) -> DateTime<Utc> {
        self.statement_time
    }

    /// The registries and the principal the statement runs with.
    #[must_use]
    pub fn plugins(&self) -> &PluginContext {
        &self.plugins
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use uni_common::Value;
    use uni_common::statement_limits::StatementLimits;

    use super::*;

    #[test]
    fn a_nested_statement_has_the_clock_of_the_outer_one() {
        let started = DateTime::UNIX_EPOCH;
        let limits = StatementLimits::new(0, Duration::ZERO).with_statement_time(started);
        Arc::new(limits).enter(|| {
            let cx = EvalCx::new(Params::new(), PluginContext::default());
            assert_eq!(cx.statement_time(), started);
        });
    }

    #[test]
    fn a_sub_plan_changes_the_parameters_only() {
        let cx = EvalCx::new(Params::new(), PluginContext::default());
        let inner = cx.with_params([("x".to_owned(), Value::Int(1))].into());
        assert!(inner.params().contains_key("x") && !cx.params().contains_key("x"));
        assert_eq!(inner.statement_time(), cx.statement_time());
    }
}
