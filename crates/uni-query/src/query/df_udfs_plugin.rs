// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Plugin-registry scalar-UDF integration for DataFusion.
//!
//! This module bridges the `uni-plugin` plugin system into DataFusion's
//! scalar-UDF surface. It lives in `uni-query` (not the dependency-light
//! `uni-query-functions` leaf crate) because it depends on `uni-plugin`
//! and `tokio` task-locals.
//!
//! Responsibilities:
//!
//! - The `SESSION_PLUGIN_REGISTRY` tokio task-local and its scope/read
//!   helpers ([`scoped_with_session_plugin_registry`],
//!   [`current_session_plugin_registry`]).
//! - Re-export of the principal task-local helpers from
//!   `uni_plugin::host::principal` so callers keep their existing
//!   `uni_query::scoped_with_principal` / `current_principal` paths.
//! - [`scoped_with_session_context`] combining both scopes.
//! - [`register_plugin_scalar_udfs`] / [`register_plugin_scalar_udfs_pair`]
//!   and the `PluginScalarUdf` DataFusion adapter (private).

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
};
use datafusion::prelude::SessionContext;
use uni_query_functions::custom_functions::{CustomFunctionRegistry, LEGACY_USER_PLUGIN_ID};

use crate::query::executor::plugin_adapter::ValueRowFn;

tokio::task_local! {
    /// Tokio task-local carrying the current `Session`'s
    /// **session-local** plugin registry across the per-query
    /// executor scope. Set by host-crate session execute paths via
    /// [`scoped_with_session_plugin_registry`]; read at the UDF
    /// registration site (`register_plugin_scalar_udfs_pair`) and at
    /// the procedure / Locy-aggregate dual-consult helpers.
    ///
    /// Propagates across `.await` points within the same task tree;
    /// does NOT propagate across `tokio::spawn` (which is fine — the
    /// per-query executor runs everything in the same task).
    pub static SESSION_PLUGIN_REGISTRY:
        std::sync::Arc<uni_plugin::PluginRegistry>;
}

tokio::task_local! {
    /// Tokio task-local carrying the database's **instance** plugin
    /// registry beside a session-local one, for the resolvers that read
    /// only task-locals (Locy predicate dispatch on the in-memory
    /// evaluation path). Set by [`scoped_with_locy_context`].
    pub static INSTANCE_PLUGIN_REGISTRY:
        std::sync::Arc<uni_plugin::PluginRegistry>;
}

/// Run `fut` inside a scope that exposes `registry` as the current
/// session-local plugin registry. Returns the future's output.
///
/// Use this at every uni-db host-crate boundary where a `Session`
/// dispatches into the executor.
pub fn scoped_with_session_plugin_registry<F: std::future::Future>(
    registry: std::sync::Arc<uni_plugin::PluginRegistry>,
    fut: F,
) -> tokio::task::futures::TaskLocalFuture<std::sync::Arc<uni_plugin::PluginRegistry>, F> {
    SESSION_PLUGIN_REGISTRY.scope(registry, fut)
}

/// Borrow the current session-local plugin registry, if any. Returns
/// `None` when the call is not inside a
/// [`scoped_with_session_plugin_registry`] scope (e.g., a query
/// against `Uni` directly with no Session in flight, or a unit test
/// invoking the executor outside the host crate).
#[must_use]
pub fn current_session_plugin_registry() -> Option<std::sync::Arc<uni_plugin::PluginRegistry>> {
    SESSION_PLUGIN_REGISTRY.try_with(|r| r.clone()).ok()
}

// §1.2 / Phase 5: the principal task-local + scope helpers moved to
// `uni_plugin::host::principal`. Re-exported here so external callers
// (`uni::api::{session,transaction}`, downstream embedders) keep their
// existing `uni_query::scoped_with_principal` / `current_principal`
// paths.
pub use uni_plugin::host::principal::{
    CURRENT_PRINCIPAL, current_principal, maybe_scope_with_principal, scoped_with_principal,
};

/// Run `fut` inside both [`scoped_with_session_plugin_registry`] and
/// the principal task-local scope in a single call.
///
/// `principal` is optional — when `None`, only the plugin-registry
/// scope is installed and [`current_principal`] returns `None` inside
/// `fut`. This matches the legacy behavior for sessions that haven't
/// authenticated.
pub async fn scoped_with_session_context<F: std::future::Future>(
    registry: std::sync::Arc<uni_plugin::PluginRegistry>,
    principal: Option<std::sync::Arc<uni_plugin::traits::connector::Principal>>,
    fut: F,
) -> F::Output {
    scoped_with_session_plugin_registry(registry, maybe_scope_with_principal(principal, fut)).await
}

/// Borrow the instance plugin registry installed by
/// [`scoped_with_locy_context`], if any.
#[must_use]
pub fn current_instance_plugin_registry() -> Option<std::sync::Arc<uni_plugin::PluginRegistry>> {
    INSTANCE_PLUGIN_REGISTRY.try_with(|r| r.clone()).ok()
}

/// Run a Locy evaluation with both plugin registries of its caller in scope:
/// `session` as the session-local registry (resolved first, as for a Cypher
/// statement on that session) and `instance` as the fallback, plus the
/// principal.
///
/// The executor's procedure, UDF and aggregate resolvers fall back to the
/// instance registry on their own; the in-memory Locy predicate dispatch reads
/// only task-locals, so it needs `instance` installed here.
pub async fn scoped_with_locy_context<F: std::future::Future>(
    session: std::sync::Arc<uni_plugin::PluginRegistry>,
    instance: std::sync::Arc<uni_plugin::PluginRegistry>,
    principal: Option<std::sync::Arc<uni_plugin::traits::connector::Principal>>,
    fut: F,
) -> F::Output {
    PluginContext::new(session, instance, principal)
        .scope(fut)
        .await
}

/// Look a plugin up in the registries one statement resolves names against:
/// `session` first, then `instance`.
///
/// This is the one lookup order for every plugin surface (procedures,
/// algorithms, aggregates, window functions, Locy aggregates, predicates and
/// generators, and the compile-time oracles derived from them): a plugin
/// registered on a session shadows an instance plugin of the same name for
/// that session's statements, as a session-registered scalar function does.
/// `instance` is skipped when it is the same registry as `session`.
///
/// Generic over the handle so a caller holding `&PluginRegistry` and one
/// holding `Arc<PluginRegistry>` (and needing the matched registry back) use
/// the same order.
pub fn resolve_plugin<R, T>(
    session: Option<R>,
    instance: Option<R>,
    mut lookup: impl FnMut(&R) -> Option<T>,
) -> Option<T>
where
    R: std::ops::Deref<Target = uni_plugin::PluginRegistry>,
{
    if let Some(found) = session.as_ref().and_then(&mut lookup) {
        return Some(found);
    }
    let instance = instance?;
    if session
        .as_ref()
        .is_some_and(|s| std::ptr::eq::<uni_plugin::PluginRegistry>(&**s, &*instance))
    {
        return None;
    }
    lookup(&instance)
}

/// [`resolve_plugin`] against the session registry in scope (the
/// [`SESSION_PLUGIN_REGISTRY`] task-local), then `instance`.
///
/// The executor-side lookups use this: the executor holds the instance
/// registry, and the session's arrives as the task-local its entry point
/// installed ([`PluginContext::scope`]).
pub fn resolve_plugin_in_scope<T>(
    instance: Option<&std::sync::Arc<uni_plugin::PluginRegistry>>,
    lookup: impl FnMut(&std::sync::Arc<uni_plugin::PluginRegistry>) -> Option<T>,
) -> Option<T> {
    let instance = instance.cloned().or_else(current_instance_plugin_registry);
    resolve_plugin(current_session_plugin_registry(), instance, lookup)
}

/// Every split of `name` with its local part in lower case, which is how
/// `uni.plugin.declare*` puts a declaration into the registry.
fn declared_splits(name: &str) -> impl Iterator<Item = uni_plugin::QName> + '_ {
    uni_plugin::QName::candidate_splits(name)
        .map(|q| uni_plugin::QName::new(q.namespace(), q.local().to_ascii_lowercase()))
}

/// The aggregate a call to `name` (as a query writes it) names in `registry`.
///
/// Every namespace split of the name as written, then of its lowercase form
/// (Cypher function names are case-insensitive), then as a declaration of that
/// spelling is stored.
fn aggregate_in(
    registry: &uni_plugin::PluginRegistry,
    name: &str,
) -> Option<(
    uni_plugin::QName,
    std::sync::Arc<uni_plugin::registry::AggregateEntry>,
)> {
    let lower = name.to_lowercase();
    uni_plugin::QName::candidate_splits(name)
        .chain(uni_plugin::QName::candidate_splits(&lower))
        .chain(declared_splits(name))
        .find_map(|q| registry.aggregate(&q).map(|e| (q, e)))
}

/// The plugin aggregate a call to `name` resolves to: the session registry in
/// scope, then `instance` (else the instance registry in scope), as every
/// plugin surface resolves ([`resolve_plugin`]).
///
/// Returns the aggregate's qualified name, its entry and the registry that
/// holds it. The planner uses the same lookup to decide whether a call is an
/// aggregate ([`is_plugin_aggregate`]) and to build it, so a call routes as an
/// aggregate exactly when it resolves to one.
#[must_use]
pub fn find_plugin_aggregate(
    instance: Option<&std::sync::Arc<uni_plugin::PluginRegistry>>,
    name: &str,
) -> Option<(
    uni_plugin::QName,
    std::sync::Arc<uni_plugin::registry::AggregateEntry>,
    std::sync::Arc<uni_plugin::PluginRegistry>,
)> {
    resolve_plugin_in_scope(instance, |r| {
        aggregate_in(r, name).map(|(q, e)| (q, e, std::sync::Arc::clone(r)))
    })
}

/// Whether a call to `name` resolves to a plugin aggregate in the registries
/// in scope ([`find_plugin_aggregate`]).
///
/// This is the answer [`uni_cypher::ast::Expr::is_aggregate`] takes from its
/// caller. It depends on the statement: a session's aggregate is one for that
/// session's statements only, and a database's for that database's only.
#[must_use]
pub fn is_plugin_aggregate(
    instance: Option<&std::sync::Arc<uni_plugin::PluginRegistry>>,
    name: &str,
) -> bool {
    find_plugin_aggregate(instance, name).is_some()
}

/// Run `f` with `instance` installed as the instance registry in scope when
/// none is, so the free functions of planning that read the scope
/// ([`is_plugin_aggregate`] with no explicit registry) see the database's
/// registry even when the statement's entry point installed only a session
/// registry or none.
pub fn with_planning_instance<R>(
    instance: &std::sync::Arc<uni_plugin::PluginRegistry>,
    f: impl FnOnce() -> R,
) -> R {
    if current_instance_plugin_registry().is_some() {
        f()
    } else {
        INSTANCE_PLUGIN_REGISTRY.sync_scope(std::sync::Arc::clone(instance), f)
    }
}

/// The built-in plugin namespaces a `uni.`-prefixed (or bare) procedure name
/// is also looked up under, after its own namespace splits.
const BUILTIN_PROCEDURE_NAMESPACES: [&str; 4] = ["uni", "builtin", "apoc-core", "custom"];

/// The procedure a user-written name (`CALL a.b.c(...)`) names in `registry`.
///
/// Every (namespace, local) split of the name first
/// ([`uni_plugin::QName::candidate_splits`], so dotted plugin ids resolve),
/// then the name without its `uni.` prefix under each built-in plugin
/// namespace (so `uni.bitwise.and` reaches `apoc-core` + `bitwise.and`), then
/// as a declaration of that spelling is stored: `declareProcedure('acme.Rate')`
/// is called as `acme.Rate`. The names under `uni.` are matched as written
/// only; none of them is declared.
/// Dispatch, the planner's checks and the read-only and authorization gates
/// all use this, under [`resolve_plugin`]'s registry order.
#[must_use]
pub fn user_procedure_in(
    registry: &uni_plugin::PluginRegistry,
    user_name: &str,
) -> Option<std::sync::Arc<uni_plugin::registry::ProcedureEntry>> {
    let stripped = user_name.strip_prefix("uni.").unwrap_or(user_name);
    uni_plugin::QName::candidate_splits(user_name)
        .find_map(|q| registry.procedure(&q))
        .or_else(|| {
            BUILTIN_PROCEDURE_NAMESPACES
                .iter()
                .find_map(|ns| registry.procedure(&uni_plugin::QName::new(*ns, stripped)))
        })
        .or_else(|| {
            if stripped.len() < user_name.len() {
                return None;
            }
            declared_splits(user_name).find_map(|q| registry.procedure(&q))
        })
}

/// Whether a statement can call something `registry` holds, or that is built
/// in, by `name`: a procedure, an algorithm or a function of any kind.
///
/// What `uni.plugin.declare*` asks before it gives a name to a declaration.
#[must_use]
pub fn is_callable_name(registry: &uni_plugin::PluginRegistry, name: &str) -> bool {
    let lower = name.to_lowercase();
    [name, lower.as_str()].iter().any(|n| {
        user_procedure_in(registry, n).is_some()
            || user_algorithm_in(registry, n).is_some()
            || crate::query::executor::procedure::builtin_procedure_mode(n).is_some()
            || aggregate_in(registry, n).is_some()
    }) || crate::query::executor::function_names::is_builtin_function(name)
        || registry
            .iter_scalars()
            .iter()
            .map(|(q, _)| q)
            .chain(registry.iter_locy_predicates().iter().map(|(q, _)| q))
            .any(|q| q.to_string().eq_ignore_ascii_case(name))
}

/// The algorithm a user-written `CALL` name names in `registry`, under the
/// namespace rules of [`user_procedure_in`].
#[must_use]
pub fn user_algorithm_in(
    registry: &uni_plugin::PluginRegistry,
    user_name: &str,
) -> Option<std::sync::Arc<uni_plugin::registry::AlgorithmEntry>> {
    let stripped = user_name.strip_prefix("uni.").unwrap_or(user_name);
    uni_plugin::QName::candidate_splits(user_name)
        .find_map(|q| registry.algorithm_entry(&q))
        .or_else(|| {
            BUILTIN_PROCEDURE_NAMESPACES
                .iter()
                .find_map(|ns| registry.algorithm_entry(&uni_plugin::QName::new(*ns, stripped)))
        })
}

/// The plugin registries and principal a statement runs with.
///
/// Every entry point that runs Cypher or Locy (a session's queries, a
/// transaction's statements, prepared statements, Locy evaluation, explain and
/// profile) builds one and runs under [`Self::scope`], and every compile-time
/// decision that depends on registered plugins reads it, so a plugin
/// registered on a session is seen the same way by all of them: the session
/// registry first, then the instance registry ([`resolve_plugin`]).
#[derive(Clone, Debug, Default)]
pub struct PluginContext {
    /// The session-local registry, resolved first. `None` for a statement with
    /// no session (an internal evaluation).
    pub session: Option<std::sync::Arc<uni_plugin::PluginRegistry>>,
    /// The database's instance registry, the fallback.
    pub instance: Option<std::sync::Arc<uni_plugin::PluginRegistry>>,
    /// Who the statement runs for; `None` is the anonymous principal.
    pub principal: Option<std::sync::Arc<uni_plugin::traits::connector::Principal>>,
    /// What the statement's transaction changed outside the graph; `None`
    /// outside a transaction.
    pub effects: Option<std::sync::Arc<uni_plugin::host::TransactionEffects>>,
}

impl PluginContext {
    /// The context of a statement on a session: its registry, the instance
    /// registry and its principal.
    #[must_use]
    pub fn new(
        session: std::sync::Arc<uni_plugin::PluginRegistry>,
        instance: std::sync::Arc<uni_plugin::PluginRegistry>,
        principal: Option<std::sync::Arc<uni_plugin::traits::connector::Principal>>,
    ) -> Self {
        Self {
            session: Some(session),
            instance: Some(instance),
            principal,
            effects: None,
        }
    }

    /// This context for the statements of the transaction `effects` belong to.
    #[must_use]
    pub fn with_effects(
        mut self,
        effects: std::sync::Arc<uni_plugin::host::TransactionEffects>,
    ) -> Self {
        self.effects = Some(effects);
        self
    }

    /// The context in scope now: the task-locals [`Self::scope`] installed.
    ///
    /// A stream polled after its entry point returned captures this while
    /// the scope is still installed and re-installs it around every poll.
    #[must_use]
    pub fn current() -> Self {
        Self {
            session: current_session_plugin_registry(),
            instance: current_instance_plugin_registry(),
            principal: current_principal(),
            effects: uni_plugin::host::current_effects(),
        }
    }

    /// The declared mode of the registered procedure `name`, for a statement
    /// under this context: the session registry's, unless that is `Read` (or
    /// absent) and the instance registry holds a more privileged one; `None`
    /// when neither holds it.
    ///
    /// Resolved as dispatch resolves the name ([`user_procedure_in`]). Every
    /// decision about what a procedure may do (the read-only check, the
    /// authorization verbs, the Locy refusals, the bound on a declared body)
    /// reads modes through this.
    #[must_use]
    pub fn procedure_mode(
        &self,
        name: &str,
    ) -> Option<uni_plugin::traits::procedure::ProcedureMode> {
        use uni_plugin::traits::procedure::ProcedureMode;
        let mode = |r: &std::sync::Arc<uni_plugin::PluginRegistry>| {
            user_procedure_in(r, name).map(|e| e.signature.mode)
        };
        match (
            self.session.as_ref().and_then(mode),
            self.instance.as_ref().and_then(mode),
        ) {
            (Some(ProcedureMode::Read), Some(other)) => Some(other),
            (Some(mode), _) => Some(mode),
            (None, other) => other,
        }
    }

    /// The context in scope ([`Self::current`]), falling back to `instance`
    /// for the database's registry when none is installed.
    #[must_use]
    pub fn current_or(instance: Option<std::sync::Arc<uni_plugin::PluginRegistry>>) -> Self {
        let mut current = Self::current();
        if current.instance.is_none() {
            current.instance = instance;
        }
        current
    }

    /// This context without its principal (an internal re-entry of an
    /// evaluation already authorized).
    #[must_use]
    pub fn without_principal(&self) -> Self {
        Self {
            principal: None,
            ..self.clone()
        }
    }

    /// Run `fut` with this context's registries and principal installed as
    /// the task-locals every resolver reads.
    ///
    /// The hints of errors and warnings are kept to names the policies let
    /// the principal read ([`crate::authz::Judge::may_show`]).
    pub async fn scope<F: std::future::Future>(&self, fut: F) -> F::Output {
        let fut = uni_common::core::names::scope(self.may_show(), fut);
        let fut = maybe_scope_with_principal(self.principal.clone(), fut);
        let effects = self.effects.clone();
        let fut = async move {
            match effects {
                Some(effects) => uni_plugin::host::CURRENT_EFFECTS.scope(effects, fut).await,
                None => fut.await,
            }
        };
        match (self.session.clone(), self.instance.clone()) {
            (Some(session), Some(instance)) => {
                INSTANCE_PLUGIN_REGISTRY
                    .scope(instance, SESSION_PLUGIN_REGISTRY.scope(session, fut))
                    .await
            }
            (Some(session), None) => SESSION_PLUGIN_REGISTRY.scope(session, fut).await,
            (None, Some(instance)) => INSTANCE_PLUGIN_REGISTRY.scope(instance, fut).await,
            (None, None) => fut.await,
        }
    }

    /// Which names of the catalog a hint may show this context's principal.
    fn may_show(&self) -> uni_common::core::names::MayShow {
        crate::authz::Judge::new(self.clone(), None).may_show()
    }

    /// [`Self::scope`] for synchronous work (planning a statement prepared
    /// for later execution).
    pub fn sync_scope<R>(&self, f: impl FnOnce() -> R) -> R {
        let f = || uni_common::core::names::sync_scope(self.may_show(), f);
        let with_effects = || match self.effects.clone() {
            Some(effects) => uni_plugin::host::CURRENT_EFFECTS.sync_scope(effects, f),
            None => f(),
        };
        let with_principal = || match self.principal.clone() {
            Some(principal) => CURRENT_PRINCIPAL.sync_scope(principal, with_effects),
            None => with_effects(),
        };
        let with_session = || match self.session.clone() {
            Some(session) => SESSION_PLUGIN_REGISTRY.sync_scope(session, with_principal),
            None => with_principal(),
        };
        match self.instance.clone() {
            Some(instance) => INSTANCE_PLUGIN_REGISTRY.sync_scope(instance, with_session),
            None => with_session(),
        }
    }

    /// [`resolve_plugin`] over this context's registries.
    pub fn resolve<T>(
        &self,
        lookup: impl FnMut(&std::sync::Arc<uni_plugin::PluginRegistry>) -> Option<T>,
    ) -> Option<T> {
        resolve_plugin(self.session.clone(), self.instance.clone(), lookup)
    }

    /// Whether a call to `name` is a plugin aggregate in this context, for
    /// compile-time checks that classify Cypher expressions
    /// ([`uni_cypher::ast::Expr::is_aggregate`]).
    #[must_use]
    pub fn is_plugin_aggregate(&self, name: &str) -> bool {
        self.resolve(|r| aggregate_in(r, name)).is_some()
    }

    /// Whether the Locy aggregate `name` is monotone, for the compiler's
    /// recursive-`FOLD` check: the registered aggregate's verdict in this
    /// context, else the built-in `M*` contract.
    #[must_use]
    pub fn locy_monotonicity(&self, name: &str) -> Option<bool> {
        crate::query::df_graph::locy_fold::locy_monotonicity_verdict_in(
            self.session.as_deref(),
            self.instance.as_deref(),
            name,
        )
    }

    /// The direction a recursive `REQUIRE` bound over `name` is checked
    /// against, resolved as [`Self::locy_monotonicity`] is.
    #[must_use]
    pub fn locy_direction(&self, name: &str) -> uni_common::locy::FoldDirection {
        crate::query::df_graph::locy_fold::locy_direction_verdict_in(
            self.session.as_deref(),
            self.instance.as_deref(),
            name,
        )
    }
}

/// The scalar plugin function `name` (as a query writes it) resolves to:
/// the session registry in scope, then `instance` ([`resolve_plugin`]).
///
/// Matches the names the DataFusion path registers a scalar under: its
/// qualified name and its local name, case-insensitively. The local name of a
/// declared function counts only when no other function has it.
#[must_use]
pub fn find_plugin_scalar(
    instance: Option<&std::sync::Arc<uni_plugin::PluginRegistry>>,
    name: &str,
) -> Option<std::sync::Arc<uni_plugin::registry::ScalarEntry>> {
    resolve_plugin_in_scope(instance, |r| {
        uni_plugin::QName::candidate_splits(name)
            .find_map(|q| r.scalar_fn(&q))
            .or_else(|| {
                let mut named = Vec::new();
                for (q, entry) in r.iter_scalars() {
                    if q.to_string().eq_ignore_ascii_case(name) {
                        return Some(entry);
                    }
                    if q.local().eq_ignore_ascii_case(name) {
                        named.push(entry);
                    }
                }
                let native = named.iter().position(|e| !e.function.is_declared());
                match native {
                    Some(i) => Some(named.swap_remove(i)),
                    None if named.len() == 1 => named.pop(),
                    None => None,
                }
            })
    })
}

/// Call the scalar plugin function `entry` on one row of Cypher values.
///
/// The row-at-a-time evaluator (property values of `CREATE`, `MERGE` and
/// `SET`) uses this; it consulted only the legacy custom-function registry,
/// so a plugin function the same statement could `RETURN` failed there with
/// "not implemented". Arguments travel as they do on the DataFusion path:
/// primitives natively, other values as the `CypherValue` codec's
/// `LargeBinary`, coerced to a declared numeric type.
///
/// # Errors
///
/// Returns the plugin's failure, or an error if a value cannot cross the
/// Arrow boundary.
pub fn invoke_plugin_scalar_row(
    entry: &uni_plugin::registry::ScalarEntry,
    name: &str,
    args: &[&uni_common::Value],
) -> anyhow::Result<uni_common::Value> {
    use datafusion::scalar::ScalarValue;
    use uni_plugin::convert::{Callee, convert_args, convert_result};
    let callee = Callee::function(name);
    uni_plugin::call::check_type_count(&callee, &entry.signature.args, args.len())?;
    let cols = args
        .iter()
        .map(|v| {
            // Primitives travel natively, every other value (bytes included)
            // as the `CypherValue` transport, as on the DataFusion path.
            ColumnarValue::Scalar(match v {
                uni_common::Value::Bytes(_) => {
                    ScalarValue::LargeBinary(Some(uni_common::cypher_value_codec::encode(v)))
                }
                _ => uni_plugin::convert::dynamic_scalar(v),
            })
        })
        .collect();
    let cols = convert_args(cols, &entry.signature.args, 1, &callee)
        .map_err(|e| crate::typed_error::anyhow_with(e.to_string(), e))?;
    let out = uni_plugin::call::invoke_scalar(entry.function.as_ref(), &entry.signature, &cols, 1)
        .map_err(|e| {
            crate::typed_error::anyhow_with(
                format!("plugin `{}` fn `{name}` failed: {e}", entry.plugin),
                e,
            )
        })?;
    let out = convert_result(out, &entry.signature.returns, 1, &callee)
        .map_err(|e| crate::typed_error::anyhow_with(e.to_string(), e))?;
    let scalar = match out {
        ColumnarValue::Scalar(s) => s,
        ColumnarValue::Array(a) => ScalarValue::try_from_array(&a, 0)
            .map_err(|e| anyhow::anyhow!("plugin fn `{name}` result: {e}"))?,
    };
    uni_query_functions::df_udfs::scalar_to_value(&scalar)
        .map_err(|e| anyhow::anyhow!("plugin fn `{name}` result: {e}"))
}

/// Two-registry variant of [`register_plugin_scalar_udfs`] — registers
/// the instance registry's scalars first, then the session registry's
/// (if present) on top. DataFusion's `register_udf` is last-write-wins
/// by registered name, so session entries shadow instance entries
/// without any explicit ordering logic.
///
/// This is the resolution path used per-query when a `Session` carries
/// a session-local plugin registry. See `proposal §5.4.2` for the
/// session-scope contract and the M8.6 follow-up plan.
///
/// # Errors
///
/// Returns an error if any UDF registration fails.
pub fn register_plugin_scalar_udfs_pair(
    ctx: &SessionContext,
    instance: &uni_plugin::PluginRegistry,
    session: Option<&uni_plugin::PluginRegistry>,
) -> DFResult<()> {
    register_plugin_scalar_udfs(ctx, instance)?;
    if let Some(session_reg) = session {
        register_plugin_scalar_udfs(ctx, session_reg)?;
    }
    Ok(())
}

/// Register every scalar function in a `PluginRegistry` as a DataFusion UDF.
///
/// M2's plugin-path DataFusion adapter — iterates
/// [`uni_plugin::PluginRegistry`] directly.
///
/// Registers each scalar as both lowercase and uppercase local-name
/// variants so Cypher's case-insensitive function-name match resolves.
/// The qname's namespace is preserved (Cypher syntax uses dotted names for
/// qualified callable references).
///
/// # Errors
///
/// Returns an error if any UDF registration fails.
pub fn register_plugin_scalar_udfs(
    ctx: &SessionContext,
    plugin_registry: &uni_plugin::PluginRegistry,
) -> DFResult<()> {
    let (declared, native): (Vec<_>, Vec<_>) = plugin_registry
        .iter_scalars()
        .into_iter()
        .partition(|(_, entry)| entry.function.is_declared());
    for (qname, entry) in native {
        let local = qname.local();
        let lower_local = local.to_lowercase();
        let upper_local = local.to_uppercase();

        // Local-name registrations — what Cypher's case-insensitive
        // lookup hits.
        if lower_local != upper_local {
            ctx.register_udf(ScalarUDF::new_from_impl(PluginScalarUdf::new(
                lower_local.clone(),
                Arc::clone(&entry),
            )));
        }
        ctx.register_udf(ScalarUDF::new_from_impl(PluginScalarUdf::new(
            upper_local,
            Arc::clone(&entry),
        )));

        // Also register under the fully-qualified name (`namespace.local`)
        // so dotted-name dispatch works.
        ctx.register_udf(ScalarUDF::new_from_impl(PluginScalarUdf::new(
            qname.to_string(),
            Arc::clone(&entry),
        )));
    }

    // A declared function takes no name that something else has: its local
    // name could be that of a built-in, or of another principal's function,
    // whose callers would then have run it.
    let locals: Vec<String> = declared
        .iter()
        .map(|(qname, _)| qname.local().to_lowercase())
        .collect();
    let taken = |name: &str| ctx.state_ref().read().scalar_functions().contains_key(name);
    let add = |name: String, entry: &std::sync::Arc<uni_plugin::registry::ScalarEntry>| {
        ctx.register_udf(ScalarUDF::new_from_impl(PluginScalarUdf::new(
            name,
            Arc::clone(entry),
        )));
    };
    for ((qname, entry), lower) in declared.iter().zip(&locals) {
        let full = qname.to_string();
        if !taken(&full) {
            add(full, entry);
        }
        let upper = lower.to_uppercase();
        if locals.iter().filter(|l| *l == lower).count() == 1 && !taken(lower) && !taken(&upper) {
            add(lower.clone(), entry);
            if upper != *lower {
                add(upper, entry);
            }
        }
    }

    // Locy filter predicates are exposed as boolean-returning scalar UDFs so a
    // plugin predicate is callable from a rule-body `WHERE` (the columnar
    // DataFusion filter path). The in-memory Locy eval paths dispatch the same
    // predicate through `locy_eval::eval_function`; both must resolve or they
    // diverge. Registered under the same case-folds + dotted name as scalars.
    for (qname, entry) in plugin_registry.iter_locy_predicates() {
        let local = qname.local();
        let lower_local = local.to_lowercase();
        let upper_local = local.to_uppercase();

        if lower_local != upper_local {
            ctx.register_udf(ScalarUDF::new_from_impl(PluginPredicateUdf::new(
                lower_local.clone(),
                Arc::clone(&entry),
            )));
        }
        ctx.register_udf(ScalarUDF::new_from_impl(PluginPredicateUdf::new(
            upper_local,
            Arc::clone(&entry),
        )));
        ctx.register_udf(ScalarUDF::new_from_impl(PluginPredicateUdf::new(
            qname.to_string(),
            Arc::clone(&entry),
        )));
    }
    Ok(())
}

/// DataFusion adapter exposing a registered [`uni_plugin::traits::locy::LocyPredicate`]
/// as a boolean-returning scalar UDF for the columnar rule-body `WHERE` path.
struct PluginPredicateUdf {
    name: String,
    entry: Arc<uni_plugin::registry::LocyPredicateEntry>,
    signature: Signature,
}

impl PluginPredicateUdf {
    fn new(name: String, entry: Arc<uni_plugin::registry::LocyPredicateEntry>) -> Self {
        let volatility = entry.signature.volatility;
        Self {
            signature: any_arguments(volatility),
            name,
            entry,
        }
    }
}

impl PluginPredicateUdf {
    fn callee(&self) -> uni_plugin::convert::Callee<'_> {
        uni_plugin::convert::Callee::new(uni_plugin::convert::CalleeKind::Predicate, &self.name)
    }
}

impl std::fmt::Debug for PluginPredicateUdf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginPredicateUdf")
            .field("name", &self.name)
            .finish()
    }
}

impl PartialEq for PluginPredicateUdf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && Arc::ptr_eq(&self.entry, &other.entry)
    }
}

impl Eq for PluginPredicateUdf {}

impl Hash for PluginPredicateUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl ScalarUDFImpl for PluginPredicateUdf {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        uni_plugin::call::check_signature(&self.callee(), &self.entry.signature.args, arg_types)?;
        Ok(DataType::Boolean)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let rows = args.number_rows;
        // Arguments cross the plugin boundary under `uni_plugin::convert`.
        let cols = uni_plugin::convert::convert_args(
            args.args,
            &self.entry.signature.args,
            rows,
            &self.callee(),
        )?;
        let arr = self.entry.predicate.evaluate(&cols, rows).map_err(|e| {
            crate::typed_error::df_error_with(
                format!("plugin predicate `{}` failed: {e}", self.name),
                e,
            )
        })?;
        Ok(ColumnarValue::Array(Arc::new(arr)))
    }
}

/// Build a shadow [`uni_plugin::PluginRegistry`] from the pure
/// [`CustomFunctionRegistry`] leaf type.
///
/// `CustomFunctionRegistry` lives in the dependency-light
/// `uni-query-functions` crate and stores only `(name, fn)` pairs. The
/// plugin-framework dispatch path (`register_plugin_scalar_udfs`) consumes a
/// `PluginRegistry`, so we mirror every legacy registration into one under
/// the reserved [`LEGACY_USER_PLUGIN_ID`] here, where the `uni-plugin`
/// dependency is available.
///
/// Each entry is wrapped in a [`ValueRowFn`] adapter and given a permissive
/// `CypherValue` signature — the actual coercion happens at the DataFusion
/// adapter ([`PluginScalarUdf`]) site.
fn plugin_registry_for_custom_functions(
    registry: &CustomFunctionRegistry,
) -> uni_plugin::PluginRegistry {
    use datafusion::logical_expr::Volatility;
    use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling};
    use uni_plugin::{Capability, CapabilitySet, PluginId, PluginRegistrar, PluginRegistry, QName};

    let pr = PluginRegistry::new();
    let plugin_id = PluginId::new(LEGACY_USER_PLUGIN_ID);
    let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);

    for (name, func) in registry.iter() {
        // `CustomFunctionRegistry` already uppercases names on registration,
        // but normalize defensively so the qname matches the plugin id's
        // namespace expectations.
        let upper = name.to_uppercase();
        let mut r = PluginRegistrar::new(plugin_id.clone(), &caps, &pr);
        let qname = QName::new(LEGACY_USER_PLUGIN_ID, &upper);
        let adapter = Arc::new(ValueRowFn::new(upper.clone(), Arc::clone(func)));
        let sig = FnSignature {
            args: vec![ArgType::Variadic(Box::new(ArgType::CypherValue))],
            returns: ArgType::CypherValue,
            volatility: Volatility::Volatile,
            null_handling: NullHandling::UserHandled,
        };
        if let Err(e) = r.scalar_fn(qname, sig, adapter) {
            tracing::warn!(error = ?e, fn_name = %upper, "shadow registration failed");
            continue;
        }
        if let Err(e) = r.commit_to_registry() {
            tracing::warn!(error = ?e, fn_name = %upper, "shadow commit failed");
        }
    }
    pr
}

/// Register the legacy [`CustomFunctionRegistry`] entries as DataFusion
/// scalar UDFs by mirroring them through the plugin-framework adapter.
///
/// This is the instance-scope, legacy `CustomFunctionRegistry` shadow path
/// (e.g. `db.register_function()` entries + apoc-core mirrors).
///
/// # Errors
///
/// Returns an error if any UDF registration fails.
pub fn register_custom_functions_as_plugin_scalars(
    ctx: &SessionContext,
    registry: &CustomFunctionRegistry,
) -> DFResult<()> {
    let shadow = plugin_registry_for_custom_functions(registry);
    register_plugin_scalar_udfs(ctx, &shadow)
}

/// DataFusion adapter wrapping a [`uni_plugin::registry::ScalarEntry`].
///
/// Inspects the plugin's `signature.returns` at construction time to pick
/// the DataFusion return type:
///
/// - `ArgType::Primitive(T)` → declares `T` directly to DataFusion, or
///   encoded values where the engine reads a `T` as something else
///   ([`uni_plugin::convert::engine_type`]). The
///   plugin's `invoke()` returns Arrow data in `T`'s native type, no
///   LargeBinary round-trip. This is the ≥ 20% perf target path for
///   primitively-typed UDFs.
/// - `ArgType::CypherValue` → declares `LargeBinary` (legacy transport).
/// - `ArgType::Vector { .. }` / `Variadic(..)` → `LargeBinary` for now.
///
/// The same adapter is used for both the local-name and qualified-name
/// registrations.
struct PluginScalarUdf {
    name: String,
    entry: Arc<uni_plugin::registry::ScalarEntry>,
    signature: Signature,
    return_type: DataType,
}

impl PluginScalarUdf {
    fn new(name: String, entry: Arc<uni_plugin::registry::ScalarEntry>) -> Self {
        // Derive volatility from the plugin's declared volatility, falling
        // back to Volatile if signature inspection fails. (The plugin's
        // FnSignature is the canonical source of truth.)
        let volatility = entry.signature.volatility;
        let return_type = derive_return_type(&entry);
        Self {
            signature: any_arguments(volatility),
            name,
            entry,
            return_type,
        }
    }
}

/// The signature of a plugin callable: any arguments, none included.
///
/// `return_type` checks them against the declaration
/// ([`uni_plugin::call::check_signature`]), whose error shows it; DataFusion's
/// own check would list its type classes. `VariadicAny` alone requires an
/// argument.
fn any_arguments(volatility: datafusion::logical_expr::Volatility) -> Signature {
    Signature::one_of(
        vec![TypeSignature::Nullary, TypeSignature::VariadicAny],
        volatility,
    )
}

/// Derive the DataFusion return type from the plugin's declared signature.
fn derive_return_type(entry: &uni_plugin::registry::ScalarEntry) -> DataType {
    use uni_plugin::traits::scalar::ArgType;
    match &entry.signature.returns {
        ArgType::Primitive(t) => uni_plugin::convert::engine_type(t),
        // CypherValue + Vector + Variadic stay on the LargeBinary path
        // (the latter two are uncommon for return types; CypherValue is
        // explicit opt-in to the legacy transport).
        _ => DataType::LargeBinary,
    }
}

impl std::fmt::Debug for PluginScalarUdf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginScalarUdf")
            .field("name", &self.name)
            .finish()
    }
}

impl PartialEq for PluginScalarUdf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && Arc::ptr_eq(&self.entry, &other.entry)
    }
}

impl Eq for PluginScalarUdf {}

impl Hash for PluginScalarUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl ScalarUDFImpl for PluginScalarUdf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        uni_plugin::call::check_signature(
            &uni_plugin::convert::Callee::function(&self.name),
            &self.entry.signature.args,
            arg_types,
        )?;
        Ok(self.return_type.clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let entry = Arc::clone(&self.entry);
        let rows = args.number_rows;
        let callee = uni_plugin::convert::Callee::function(&self.name);
        // Arguments and the result follow the plugin-boundary contract
        // (`uni_plugin::convert`): exact widening, a lossy value is a
        // `TypeError`, never truncated.
        let cols =
            uni_plugin::convert::convert_args(args.args, &entry.signature.args, rows, &callee)?;
        let out =
            uni_plugin::call::invoke_scalar(entry.function.as_ref(), &entry.signature, &cols, rows)
                .map_err(|e| {
                    crate::typed_error::df_error_with(
                        format!("plugin `{}` fn `{}` failed: {e}", entry.plugin, self.name),
                        e,
                    )
                })?;
        uni_plugin::convert::convert_result(out, &entry.signature.returns, rows, &callee)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // `SessionContext::udf` is a `FunctionRegistry` trait method; bring the
    // trait into scope so the registration assertions resolve. `Volatility`
    // is used only by the in-test plugin fixtures.
    use datafusion::execution::FunctionRegistry;
    use datafusion::logical_expr::Volatility;

    #[test]
    fn test_register_plugin_scalars_routes_through_plugin_registry() {
        // M2 facade test: register a scalar via the legacy
        // CustomFunctionRegistry, then verify that calling
        // `register_plugin_scalar_udfs` against its `plugin_registry()`
        // exposes the same fn through DataFusion under both case-folds and
        // the fully-qualified namespace.
        use uni_common::Value;
        use uni_query_functions::custom_functions::{CustomFunctionRegistry, CustomScalarFn};

        let mut reg = CustomFunctionRegistry::new();
        let f: CustomScalarFn =
            Arc::new(|_args: &[Value]| Ok(Value::String("plugin-path".to_owned())));
        reg.register("MYFN".to_owned(), f);

        let ctx = SessionContext::new();
        register_custom_functions_as_plugin_scalars(&ctx, &reg).unwrap();

        // Local-name lowercase form (Cypher case-insensitive dispatch).
        assert!(ctx.udf("myfn").is_ok());
        // Uppercase local name.
        assert!(ctx.udf("MYFN").is_ok());
        // Fully-qualified namespace form.
        let qname = format!("{LEGACY_USER_PLUGIN_ID}.MYFN");
        assert!(ctx.udf(&qname).is_ok());
    }

    #[test]
    fn test_native_arrow_udf_declares_primitive_return_type() {
        // M2 fast path: a plugin declaring `ArgType::Primitive(Float64)` as
        // its return type should produce a DataFusion UDF whose
        // `return_type` is `Float64`, not `LargeBinary`. This eliminates
        // the per-row LargeBinary round-trip.
        use std::sync::OnceLock;
        use uni_plugin::FnError;
        use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};
        use uni_plugin::{
            Capability, CapabilitySet, PluginId, PluginRegistrar, PluginRegistry, QName,
        };

        struct DoubleIt;
        impl ScalarPluginFn for DoubleIt {
            fn signature(&self) -> &FnSignature {
                static S: OnceLock<FnSignature> = OnceLock::new();
                S.get_or_init(|| FnSignature {
                    args: vec![ArgType::Primitive(DataType::Float64)],
                    returns: ArgType::Primitive(DataType::Float64),
                    volatility: Volatility::Immutable,
                    null_handling: NullHandling::PropagateNulls,
                })
            }
            fn invoke(
                &self,
                args: &[ColumnarValue],
                _rows: usize,
            ) -> Result<ColumnarValue, FnError> {
                Ok(args.first().cloned().unwrap())
            }
        }

        let pr = PluginRegistry::new();
        let caps = CapabilitySet::from_iter_of([Capability::ScalarFn]);
        let mut r = PluginRegistrar::new(PluginId::new("test.fast"), &caps, &pr);
        r.scalar_fn(
            QName::new("test.fast", "double"),
            FnSignature {
                args: vec![ArgType::Primitive(DataType::Float64)],
                returns: ArgType::Primitive(DataType::Float64),
                volatility: Volatility::Immutable,
                null_handling: NullHandling::PropagateNulls,
            },
            Arc::new(DoubleIt),
        )
        .unwrap();
        r.commit_to_registry().unwrap();

        let ctx = SessionContext::new();
        register_plugin_scalar_udfs(&ctx, &pr).unwrap();

        // Resolve the UDF and ask DataFusion for its return type.
        let udf = ctx.udf("double").expect("udf registered");
        let rt = udf.return_type(&[DataType::Float64]).unwrap();
        assert_eq!(
            rt,
            DataType::Float64,
            "primitive-typed plugin should declare Float64 directly, not LargeBinary"
        );
    }
}
