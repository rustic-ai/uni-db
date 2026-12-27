// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Function-name resolution for row-evaluated expressions, before execution.
//!
//! A `RETURN` or `WHERE` expression is compiled against the statement's
//! DataFusion session, whose UDF registry holds every function the statement
//! may call: the built-in Cypher UDFs, the `db.functions()` custom functions,
//! and the plugin scalars of the database and of the session. A call to a
//! name none of them registers is refused there (`resolve_udfs`), before any
//! row is read.
//!
//! Property values of `CREATE`, `MERGE` and `SET`, `FOREACH` lists and
//! standalone `CALL` arguments are evaluated a row at a time instead, and
//! looked a function up only when a row reached the call: over no rows, or in
//! a `CASE` branch no row took, an unknown function was never reported.
//! [`Executor::check_row_evaluated_functions`] resolves every call in those
//! positions against the same registry before the statement runs.

// Rust guideline compliant

use std::sync::Arc;

use anyhow::Result;
use datafusion::prelude::SessionContext;
use uni_cypher::ast::{Expr, Pattern, PatternElement, SetClause, SetItem};
use uni_query_functions::functions;

use super::core::Executor;
use crate::query::planner::LogicalPlan;

/// A function call found in a row-evaluated position: the name as written
/// and its number of arguments.
type Call = (String, usize);

impl Executor {
    /// Register the functions this statement may call, beyond the built-in
    /// Cypher UDFs, on `session`: the `db.functions()` custom functions, then
    /// the instance plugin scalars, then the session's (each registration
    /// shadows an earlier one of the same name).
    ///
    /// # Errors
    ///
    /// Returns an error if a UDF registration fails.
    pub(crate) fn register_statement_functions(
        &self,
        session: &SessionContext,
        host_plugin_registry: Option<&Arc<uni_plugin::PluginRegistry>>,
        session_local_registry: Option<&Arc<uni_plugin::PluginRegistry>>,
    ) -> Result<()> {
        // Instance-scope, legacy `CustomFunctionRegistry` shadow path
        // (db.register_function() entries + apoc-core mirrors). Routed
        // through the plugin-registry adapter (plugin-fw).
        if let Some(registry) = self.custom_function_registry.as_deref() {
            crate::query::df_udfs_plugin::register_custom_functions_as_plugin_scalars(
                session, registry,
            )?;
        }
        // Instance-scope, **host** plugin registry (M8.6 follow-up):
        // `Uni::load_python_plugin` / `Uni::load_rhai_plugin` /
        // `Uni::load_wasm_*` and other host-level plugin-load paths
        // register into `UniInner.plugin_registry`. The executor reaches
        // that registry via the procedure-registry's attached handle (set
        // by `Uni::build` at construction time).
        if let Some(host_pr) = host_plugin_registry {
            crate::query::df_udfs_plugin::register_plugin_scalar_udfs(session, host_pr)?;
        }
        // Session-scope (M8.6): registered last so they shadow instance
        // entries by name (DataFusion's `register_udf` is last-write-wins).
        if let Some(session_local) = session_local_registry {
            crate::query::df_udfs_plugin::register_plugin_scalar_udfs(session, session_local)?;
        }
        Ok(())
    }

    /// Check `plan` as running it would before reading a row, without
    /// running it: what EXPLAIN refuses.
    ///
    /// EXPLAIN built only the logical plan, so a statement that running
    /// refuses at planning (a function nothing registers, in a `RETURN` or a
    /// `CREATE` value, an argument type a plugin never accepts) was explained
    /// anyway. This runs both planning-time checks of execution: the
    /// row-evaluated function names (`check_row_evaluated_functions`)
    /// and the physical plan, which is built and dropped. DDL and admin plans
    /// build no physical plan when they run either.
    ///
    /// # Errors
    ///
    /// The error running the statement would raise at planning.
    pub async fn check_plan(
        &self,
        plan: &LogicalPlan,
        prop_manager: &uni_store::runtime::property_manager::PropertyManager,
        params: &uni_common::Params,
    ) -> Result<()> {
        self.check_row_evaluated_functions(plan)?;
        if self.is_ddl_or_admin(plan) {
            return Ok(());
        }
        self.plan_physical_only(plan, prop_manager, params).await
    }

    /// Refuse a call to a function nothing registers, or with a number of
    /// arguments a plugin function does not take, in a row-evaluated position
    /// of `plan`, before any of it runs.
    ///
    /// The positions are the property values of `CREATE` and `MERGE`
    /// patterns, the values of `SET` items (and of `MERGE`'s `ON CREATE` /
    /// `ON MATCH`), `FOREACH` lists, and `CALL` arguments, at any depth of the
    /// plan. Each call resolves as the same call in a `RETURN` would: the
    /// built-in functions, whose number of arguments is checked too, then the
    /// statement's registered UDFs ([`Self::register_statement_functions`]). A statement
    /// with no call in those positions costs one walk of its plan.
    ///
    /// # Errors
    ///
    /// Returns `SyntaxError: UnknownFunction` or
    /// `SyntaxError: InvalidNumberOfArguments` naming the first such function.
    pub(crate) fn check_row_evaluated_functions(&self, plan: &LogicalPlan) -> Result<()> {
        let mut calls: Vec<Call> = Vec::new();
        collect_plan_calls(plan, &mut calls);
        for (name, count) in &calls {
            functions::check_arity(name, *count)?;
        }
        calls.retain(|(name, _)| !functions::is_function(name) && !functions::is_aggregate(name));
        if calls.is_empty() {
            return Ok(());
        }
        calls.sort();
        calls.dedup();

        let host = self
            .procedure_registry
            .as_ref()
            .and_then(|pr| pr.plugin_registry());
        // Cheap pass, without building a session: the Cypher UDFs of the
        // shared template, plugin scalars in scope and custom functions.
        let template_udfs = self
            .df_session_template
            .as_deref()
            .map(SessionContext::state_ref);
        let mut unresolved: Vec<&Call> = Vec::new();
        for call in &calls {
            let (name, arity) = call;
            let udf = name.to_lowercase();
            let in_template = template_udfs
                .as_ref()
                .is_some_and(|s| s.read().scalar_functions().contains_key(&udf));
            let custom = self
                .custom_function_registry
                .as_deref()
                .is_some_and(|r| r.get(name).is_some());
            if in_template || custom {
                continue;
            }
            match crate::query::df_udfs_plugin::find_plugin_scalar(host.as_ref(), name) {
                Some(entry) => uni_plugin::call::check_type_count(
                    &uni_plugin::convert::Callee::function(name),
                    &entry.signature.args,
                    *arity,
                )?,
                None => unresolved.push(call),
            }
        }
        if unresolved.is_empty() {
            return Ok(());
        }

        // Confirm against the registry the statement's own session would
        // hold before refusing anything.
        let session = SessionContext::new();
        crate::query::df_udfs::register_cypher_udfs(&session)?;
        let session_local = crate::query::df_udfs_plugin::current_session_plugin_registry();
        self.register_statement_functions(&session, host.as_ref(), session_local.as_ref())?;
        let state = session.state();
        for (name, _) in unresolved {
            if !state.scalar_functions().contains_key(&name.to_lowercase()) {
                return Err(anyhow::Error::new(crate::query::df_expr::unknown_function(
                    name,
                )));
            }
        }
        Ok(())
    }
}

/// Whether `name`, in any case, is a function of the engine: one of the table
/// ([`uni_query_functions::functions`]), or a UDF the compiler uses.
#[must_use]
pub(crate) fn is_builtin_function(name: &str) -> bool {
    static UDFS: std::sync::LazyLock<std::collections::HashSet<String>> =
        std::sync::LazyLock::new(|| {
            let session = SessionContext::new();
            // A failed registration leaves the names registered before it.
            if let Err(e) = crate::query::df_udfs::register_cypher_udfs(&session) {
                tracing::error!(error = %e, "could not list the built-in functions");
            }
            let state = session.state();
            state
                .scalar_functions()
                .keys()
                .map(|name| name.to_lowercase())
                .collect()
        });
    functions::is_function(name)
        || functions::is_aggregate(name)
        || UDFS.contains(&name.to_lowercase())
}

/// Collect the calls in every row-evaluated position of `plan` and of the
/// plans below it.
fn collect_plan_calls(plan: &LogicalPlan, calls: &mut Vec<Call>) {
    match plan {
        LogicalPlan::ProcedureCall { arguments, .. } => {
            for arg in arguments {
                collect_expr_calls(arg, calls);
            }
        }
        LogicalPlan::Create { pattern, .. } => collect_pattern_calls(pattern, calls),
        LogicalPlan::CreateBatch { patterns, .. } => {
            for pattern in patterns {
                collect_pattern_calls(pattern, calls);
            }
        }
        LogicalPlan::Merge {
            pattern,
            on_match,
            on_create,
            ..
        } => {
            collect_pattern_calls(pattern, calls);
            for clause in [on_match, on_create].into_iter().flatten() {
                collect_set_clause_calls(clause, calls);
            }
        }
        LogicalPlan::Set { items, .. } => {
            for item in items {
                collect_set_item_calls(item, calls);
            }
        }
        LogicalPlan::Foreach { list, .. } => collect_expr_calls(list, calls),
        _ => {}
    }
    for child in plan.children() {
        collect_plan_calls(child, calls);
    }
}

fn collect_pattern_calls(pattern: &Pattern, calls: &mut Vec<Call>) {
    fn element(e: &PatternElement, calls: &mut Vec<Call>) {
        match e {
            PatternElement::Node(n) => {
                if let Some(p) = &n.properties {
                    collect_expr_calls(p, calls);
                }
            }
            PatternElement::Relationship(r) => {
                if let Some(p) = &r.properties {
                    collect_expr_calls(p, calls);
                }
            }
            PatternElement::Parenthesized { pattern, .. } => {
                for inner in &pattern.elements {
                    element(inner, calls);
                }
            }
        }
    }
    for path in &pattern.paths {
        for e in &path.elements {
            element(e, calls);
        }
    }
}

fn collect_set_clause_calls(clause: &SetClause, calls: &mut Vec<Call>) {
    for item in &clause.items {
        collect_set_item_calls(item, calls);
    }
}

fn collect_set_item_calls(item: &SetItem, calls: &mut Vec<Call>) {
    match item {
        SetItem::Property { value, .. }
        | SetItem::Variable { value, .. }
        | SetItem::VariablePlus { value, .. } => collect_expr_calls(value, calls),
        SetItem::Labels { .. } => {}
    }
}

fn collect_expr_calls(expr: &Expr, calls: &mut Vec<Call>) {
    if let Expr::FunctionCall { name, args, .. } = expr {
        calls.push((name.clone(), args.len()));
    }
    expr.for_each_child(&mut |child| collect_expr_calls(child, calls));
}
