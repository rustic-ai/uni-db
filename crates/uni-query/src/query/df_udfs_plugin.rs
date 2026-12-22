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

/// The aggregate a call to `name` (as a query writes it) names in `registry`.
///
/// Every namespace split of the name as written, then of its lowercase form
/// (Cypher function names are case-insensitive).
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
/// namespace (so `uni.bitwise.and` reaches `apoc-core` + `bitwise.and`).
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
        }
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
        }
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
    pub async fn scope<F: std::future::Future>(&self, fut: F) -> F::Output {
        let fut = maybe_scope_with_principal(self.principal.clone(), fut);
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

    /// [`Self::scope`] for synchronous work (planning a statement prepared
    /// for later execution).
    pub fn sync_scope<R>(&self, f: impl FnOnce() -> R) -> R {
        let with_principal = || match self.principal.clone() {
            Some(principal) => CURRENT_PRINCIPAL.sync_scope(principal, f),
            None => f(),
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
/// qualified name and its local name, case-insensitively.
#[must_use]
pub fn find_plugin_scalar(
    instance: Option<&std::sync::Arc<uni_plugin::PluginRegistry>>,
    name: &str,
) -> Option<std::sync::Arc<uni_plugin::registry::ScalarEntry>> {
    resolve_plugin_in_scope(instance, |r| {
        uni_plugin::QName::candidate_splits(name)
            .find_map(|q| r.scalar_fn(&q))
            .or_else(|| {
                r.iter_scalars()
                    .into_iter()
                    .find(|(q, _)| {
                        q.to_string().eq_ignore_ascii_case(name)
                            || q.local().eq_ignore_ascii_case(name)
                    })
                    .map(|(_, entry)| entry)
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
    args: &[uni_common::Value],
) -> anyhow::Result<uni_common::Value> {
    use datafusion::scalar::ScalarValue;
    use uni_common::Value;
    let declared = &entry.signature.args;
    let cols = args
        .iter()
        .enumerate()
        .map(|(i, v)| {
            let scalar = match v {
                Value::Null => ScalarValue::Null,
                Value::Bool(b) => ScalarValue::Boolean(Some(*b)),
                Value::Int(n) => ScalarValue::Int64(Some(*n)),
                Value::Float(f) => ScalarValue::Float64(Some(*f)),
                Value::String(s) => ScalarValue::Utf8(Some(s.clone())),
                other => {
                    ScalarValue::LargeBinary(Some(uni_common::cypher_value_codec::encode(other)))
                }
            };
            coerce_plugin_scalar_arg(
                ColumnarValue::Scalar(scalar),
                declared_arg_type(declared, i),
                1,
                i,
                name,
            )
        })
        .collect::<DFResult<Vec<_>>>()
        .map_err(|e| anyhow::anyhow!("plugin fn `{name}`: {e}"))?;
    let out = entry
        .function
        .invoke(&cols, 1)
        .map_err(|e| anyhow::anyhow!("plugin `{}` fn `{name}` failed: {e}", entry.plugin))?;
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
    for (qname, entry) in plugin_registry.iter_scalars() {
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
            signature: Signature::new(TypeSignature::VariadicAny, volatility),
            name,
            entry,
        }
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
        self.name == other.name && self.signature == other.signature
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
    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let rows = args.number_rows;
        let arr = self
            .entry
            .predicate
            .evaluate(&args.args, rows)
            .map_err(|e| {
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
/// - `ArgType::Primitive(T)` → declares `T` directly to DataFusion. The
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
        // `VariadicAny` alone requires at least one argument, so a function
        // declared with no arguments could be registered but never called
        // ("does not support zero arguments"). Admit the nullary call too.
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Nullary, TypeSignature::VariadicAny],
                volatility,
            ),
            name,
            entry,
            return_type,
        }
    }
}

/// Derive the DataFusion return type from the plugin's declared signature.
fn derive_return_type(entry: &uni_plugin::registry::ScalarEntry) -> DataType {
    use uni_plugin::traits::scalar::ArgType;
    match &entry.signature.returns {
        ArgType::Primitive(t) => t.clone(),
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

/// Resolve the declared [`ArgType`] for positional argument `i`, transparently
/// unwrapping a trailing `Variadic(..)` so arguments beyond the fixed prefix
/// inherit the variadic element type.
fn declared_arg_type(
    args: &[uni_plugin::traits::scalar::ArgType],
    i: usize,
) -> Option<&uni_plugin::traits::scalar::ArgType> {
    use uni_plugin::traits::scalar::ArgType;
    let raw = match args.get(i) {
        Some(a) => Some(a),
        // Past the fixed args: only a trailing variadic keeps matching.
        None => match args.last() {
            Some(v @ ArgType::Variadic(_)) => Some(v),
            _ => None,
        },
    };
    match raw {
        Some(ArgType::Variadic(inner)) => Some(inner.as_ref()),
        other => other,
    }
}

/// How an argument of Arrow type `actual` reaches a parameter declared
/// `Primitive(declared)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ArgConversion {
    /// Already the declared type.
    Identity,
    /// A cast every value survives unchanged (`Int32` to `Int64`, `UInt8` to
    /// `Float64`, `Float32` to `Float64`, `Utf8View` to `Utf8`, a NULL column).
    Widen,
    /// A cast that holds only for some values (`Int64` to `Int32`, `Int64` to
    /// `Float64` past 2^53, an integral `Float64` to `Int64`): checked per value.
    Checked,
    /// The `CypherValue` transport (`LargeBinary`): each value is decoded and
    /// converted on its own.
    Decode,
    /// No value of `actual` converts to `declared`.
    Refused,
}

/// Whether `t` is one of the string types a declared `Utf8` accepts.
fn is_string_type(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

/// Whether `t` is an integer or floating-point type.
fn is_numeric_type(t: &DataType) -> bool {
    t.is_integer() || t.is_floating()
}

/// Bits of precision a value of the numeric type `t` carries exactly.
fn exact_bits(t: &DataType) -> Option<(u32, bool)> {
    // (significant bits, signed)
    Some(match t {
        DataType::Int8 => (7, true),
        DataType::Int16 => (15, true),
        DataType::Int32 => (31, true),
        DataType::Int64 => (63, true),
        DataType::UInt8 => (8, false),
        DataType::UInt16 => (16, false),
        DataType::UInt32 => (32, false),
        DataType::UInt64 => (64, false),
        _ => return None,
    })
}

/// The conversion an argument of type `actual` takes to the declared type.
fn arg_conversion(declared: &DataType, actual: &DataType) -> ArgConversion {
    if declared == actual {
        return ArgConversion::Identity;
    }
    if actual == &DataType::Null {
        return ArgConversion::Widen;
    }
    if actual == &DataType::LargeBinary {
        return ArgConversion::Decode;
    }
    if is_string_type(declared) && is_string_type(actual) {
        return ArgConversion::Widen;
    }
    if !(is_numeric_type(declared) && is_numeric_type(actual)) {
        return ArgConversion::Refused;
    }
    let widens = match (exact_bits(actual), exact_bits(declared)) {
        // Integer to integer: every value fits when the target has at least
        // as many value bits and does not drop the sign.
        (Some((from, from_signed)), Some((to, to_signed))) => {
            (from_signed == to_signed && from <= to) || (!from_signed && to_signed && from < to)
        }
        // Integer to float: exact while the integer fits the mantissa.
        (Some((from, _)), None) => match declared {
            DataType::Float64 => from <= 53,
            DataType::Float32 => from <= 24,
            _ => false,
        },
        // Float to float: exact when the target is at least as wide.
        (None, None) => matches!(
            (actual, declared),
            (DataType::Float16, DataType::Float32 | DataType::Float64)
                | (DataType::Float32, DataType::Float64)
        ),
        // Float to integer: only integral values in range.
        (None, Some(_)) => false,
    };
    if widens {
        ArgConversion::Widen
    } else {
        ArgConversion::Checked
    }
}

/// `message` as a DataFusion error carrying the typed engine error it is:
/// a `TypeError:` refusal as [`uni_common::UniError::Type`], a planning-time
/// `SyntaxError:` as [`uni_common::UniError::Parse`]. The API reads the kind
/// from the source (`UniError::recover`), not from the text.
fn typed_refusal(message: String) -> datafusion::error::DataFusionError {
    let typed = if message.starts_with("SyntaxError:") {
        uni_common::UniError::Parse {
            message,
            position: None,
            line: None,
            column: None,
            context: None,
        }
    } else {
        uni_common::UniError::Type {
            expected: message,
            actual: String::new(),
        }
    };
    datafusion::error::DataFusionError::External(Box::new(typed))
}

/// The error for an argument whose type never converts to the declared one.
fn inconvertible_argument_error(
    prefix: &str,
    fn_name: &str,
    arg_idx: usize,
    declared: &DataType,
    actual: &DataType,
) -> String {
    format!(
        "{prefix}: InvalidArgumentType - plugin function `{fn_name}`: argument {} declares \
         {declared} but receives {actual}, which does not convert to it; pass a value of the \
         declared type",
        arg_idx + 1,
    )
}

/// The error for a value the declared type cannot represent exactly.
fn unrepresentable_value_error(
    fn_name: &str,
    arg_idx: usize,
    declared: &DataType,
    shown: &str,
    actual: &str,
) -> datafusion::error::DataFusionError {
    typed_refusal(format!(
        "TypeError: InvalidArgumentValue - plugin function `{fn_name}`: argument {} declares \
         {declared}, but a row carried {shown} ({actual}), which {declared} cannot represent \
         exactly; convert it explicitly (toInteger(), toFloat(), round()) or declare a wider type",
        arg_idx + 1,
    ))
}

/// Cast `array` to `target`, refusing any value that does not survive the
/// cast unchanged (overflow, a fractional float to an integer, an integer
/// past the float mantissa).
fn cast_exact(
    array: &arrow::array::ArrayRef,
    target: &DataType,
    check: bool,
    fn_name: &str,
    arg_idx: usize,
) -> DFResult<arrow::array::ArrayRef> {
    use arrow::compute::{CastOptions, cast_with_options};

    let opts = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let refuse_row = |row: usize| {
        let shown = datafusion::scalar::ScalarValue::try_from_array(array, row)
            .map_or_else(|_| "a value".to_owned(), |v| v.to_string());
        unrepresentable_value_error(
            fn_name,
            arg_idx,
            target,
            &shown,
            &array.data_type().to_string(),
        )
    };
    // The first row whose value fails the round trip, for the error.
    let first_bad_row = || {
        (0..array.len())
            .find(|&row| {
                let one = array.slice(row, 1);
                match cast_with_options(&one, target, &opts)
                    .and_then(|c| cast_with_options(&c, one.data_type(), &opts))
                {
                    Ok(back) => arrow::compute::kernels::cmp::distinct(&one, &back)
                        .map(|d| d.value(0))
                        .unwrap_or(true),
                    Err(_) => true,
                }
            })
            .unwrap_or(0)
    };
    let converted = match cast_with_options(array, target, &opts) {
        Ok(c) => c,
        Err(_) => return Err(refuse_row(first_bad_row())),
    };
    if !check {
        return Ok(converted);
    }
    let back = match cast_with_options(&converted, array.data_type(), &opts) {
        Ok(b) => b,
        Err(_) => return Err(refuse_row(first_bad_row())),
    };
    let differs = arrow::compute::kernels::cmp::distinct(array, &back)?;
    if differs.true_count() > 0 {
        let row = (0..differs.len()).find(|&r| differs.value(r)).unwrap_or(0);
        return Err(refuse_row(row));
    }
    Ok(converted)
}

/// Decode the `CypherValue` transport column `array` into `target`, value by
/// value.
fn decode_to_declared(
    array: &arrow::array::ArrayRef,
    target: &DataType,
    fn_name: &str,
    arg_idx: usize,
) -> DFResult<arrow::array::ArrayRef> {
    use arrow::array::{Array, LargeBinaryArray};
    use datafusion::scalar::ScalarValue;
    use uni_common::Value;

    let lb = array
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Internal(format!(
                "plugin function `{fn_name}`: argument {} is not LargeBinary",
                arg_idx + 1
            ))
        })?;
    let typed_null = ScalarValue::try_from(target)?;
    let mut out: Vec<ScalarValue> = Vec::with_capacity(lb.len());
    for row in 0..lb.len() {
        if lb.is_null(row) || lb.value(row).is_empty() {
            out.push(typed_null.clone());
            continue;
        }
        let value = uni_store::storage::arrow_convert::arrow_to_value(array.as_ref(), row, None)
            .map_err(|e| {
                datafusion::error::DataFusionError::Execution(format!(
                    "plugin function `{fn_name}`: argument {} row {row} could not be decoded: {e}",
                    arg_idx + 1
                ))
            })?
            .canonical_entity();
        let natural = match &value {
            Value::Null => {
                out.push(typed_null.clone());
                continue;
            }
            Value::Bool(b) => ScalarValue::Boolean(Some(*b)),
            Value::Int(i) => ScalarValue::Int64(Some(*i)),
            Value::Float(f) => ScalarValue::Float64(Some(*f)),
            Value::String(s) => ScalarValue::Utf8(Some(s.clone())),
            other => {
                return Err(typed_refusal(format!(
                    "TypeError: InvalidArgumentType - plugin function `{fn_name}`: argument {} \
                     declares {target}, but a row carried {other:?}, which does not convert \
                     to it; pass a value of the declared type",
                    arg_idx + 1,
                )));
            }
        };
        let natural_type = natural.data_type();
        let converted = match arg_conversion(target, &natural_type) {
            ArgConversion::Identity => natural,
            ArgConversion::Widen | ArgConversion::Checked => {
                let one = natural.to_array_of_size(1)?;
                let cast = cast_exact(&one, target, true, fn_name, arg_idx)?;
                ScalarValue::try_from_array(&cast, 0)?
            }
            ArgConversion::Decode | ArgConversion::Refused => {
                return Err(unrepresentable_value_error(
                    fn_name,
                    arg_idx,
                    target,
                    &natural.to_string(),
                    &natural_type.to_string(),
                ));
            }
        };
        out.push(converted);
    }
    if out.is_empty() {
        return Ok(arrow::array::new_empty_array(target));
    }
    ScalarValue::iter_to_array(out)
}

/// Convert one plugin-scalar argument to the Arrow type its signature
/// declares for it.
///
/// A plugin function downcasts each argument to the type it declares, so an
/// argument of any other type made it fail (or, in an after-commit trigger
/// predicate, made the trigger not fire). Every value the declared type
/// represents exactly is converted: any integer or float width to a declared
/// numeric type, any string type to `Utf8`, a NULL column, and the
/// `CypherValue` transport (`LargeBinary`, a schemaless property), decoded
/// value by value. A value the declared type cannot represent exactly (a
/// fractional float where an integer is declared, an integer out of range) is
/// a `TypeError: InvalidArgumentValue`; an argument whose type never converts
/// is a `TypeError: InvalidArgumentType` (the DataFusion path refuses it at
/// planning, in [`PluginScalarUdf::return_type`]).
///
/// Arguments declared `CypherValue`, `Vector` or with no declaration pass
/// through unchanged.
fn coerce_plugin_scalar_arg(
    col: ColumnarValue,
    declared: Option<&uni_plugin::traits::scalar::ArgType>,
    rows: usize,
    arg_idx: usize,
    fn_name: &str,
) -> DFResult<ColumnarValue> {
    use uni_plugin::traits::scalar::ArgType;

    let Some(ArgType::Primitive(target)) = declared else {
        return Ok(col);
    };
    let actual = col.data_type();
    let conversion = arg_conversion(target, &actual);
    if conversion == ArgConversion::Identity {
        return Ok(col);
    }
    if conversion == ArgConversion::Refused {
        return Err(typed_refusal(inconvertible_argument_error(
            "TypeError",
            fn_name,
            arg_idx,
            target,
            &actual,
        )));
    }
    let scalar = matches!(col, ColumnarValue::Scalar(_));
    let array = col.to_array(if scalar { 1 } else { rows })?;
    let converted = match conversion {
        ArgConversion::Widen => cast_exact(&array, target, false, fn_name, arg_idx)?,
        ArgConversion::Checked => cast_exact(&array, target, true, fn_name, arg_idx)?,
        ArgConversion::Decode => decode_to_declared(&array, target, fn_name, arg_idx)?,
        ArgConversion::Identity | ArgConversion::Refused => {
            unreachable!("returned above")
        }
    };
    if scalar {
        Ok(ColumnarValue::Scalar(
            datafusion::scalar::ScalarValue::try_from_array(&converted, 0)?,
        ))
    } else {
        Ok(ColumnarValue::Array(converted))
    }
}

/// Refuse, at planning, an argument whose type never converts to the type
/// the plugin function declares for it ([`arg_conversion`]).
fn check_plugin_scalar_arg_types(
    fn_name: &str,
    declared: &[uni_plugin::traits::scalar::ArgType],
    arg_types: &[DataType],
) -> DFResult<()> {
    use uni_plugin::traits::scalar::ArgType;
    for (i, actual) in arg_types.iter().enumerate() {
        if let Some(ArgType::Primitive(target)) = declared_arg_type(declared, i)
            && arg_conversion(target, actual) == ArgConversion::Refused
        {
            return Err(typed_refusal(inconvertible_argument_error(
                "SyntaxError",
                fn_name,
                i,
                target,
                actual,
            )));
        }
    }
    Ok(())
}

impl PartialEq for PluginScalarUdf {
    fn eq(&self, other: &Self) -> bool {
        self.signature == other.signature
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
        check_plugin_scalar_arg_types(&self.name, &self.entry.signature.args, arg_types)?;
        Ok(self.return_type.clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let entry = Arc::clone(&self.entry);
        let rows = args.number_rows;
        // Convert every argument to the type the plugin declares for it: any
        // exactly-representable width, and schemaless (LargeBinary) property
        // values, without an explicit toInteger()/toFloat() wrapper (REQ-4).
        let declared = &entry.signature.args;
        let cols = args
            .args
            .into_iter()
            .enumerate()
            .map(|(i, col)| {
                coerce_plugin_scalar_arg(col, declared_arg_type(declared, i), rows, i, &self.name)
            })
            .collect::<DFResult<Vec<_>>>()?;
        entry.function.invoke(&cols, rows).map_err(|e| {
            crate::typed_error::df_error_with(
                format!("plugin `{}` fn `{}` failed: {e}", entry.plugin, self.name),
                e,
            )
        })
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

    /// `coerce_plugin_scalar_arg` over an array of `values` cast to `from`,
    /// declared `to`.
    fn coerce_to(
        from: &DataType,
        to: DataType,
        values: Vec<Option<i64>>,
    ) -> DFResult<arrow::array::ArrayRef> {
        use uni_plugin::traits::scalar::ArgType;
        let source: arrow::array::ArrayRef = Arc::new(arrow::array::Int64Array::from(values));
        let typed = arrow::compute::cast(&source, from).unwrap();
        let declared = ArgType::Primitive(to);
        match coerce_plugin_scalar_arg(
            ColumnarValue::Array(typed.clone()),
            Some(&declared),
            typed.len(),
            0,
            "t.f",
        )? {
            ColumnarValue::Array(a) => Ok(a),
            ColumnarValue::Scalar(s) => s.to_array(),
        }
    }

    #[test]
    fn every_integer_and_float_width_widens_to_int64_and_float64() {
        for from in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float16,
            DataType::Float32,
            DataType::Float64,
        ] {
            for to in [DataType::Int64, DataType::Float64] {
                let out = coerce_to(&from, to.clone(), vec![Some(7), None, Some(0)])
                    .unwrap_or_else(|e| panic!("{from} -> {to}: {e}"));
                assert_eq!(out.data_type(), &to, "{from} -> {to}");
                let back = arrow::compute::cast(&out, &DataType::Int64).unwrap();
                let back = back
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .unwrap();
                assert_eq!(
                    back.iter().collect::<Vec<_>>(),
                    vec![Some(7), None, Some(0)],
                    "{from} -> {to}"
                );
            }
        }
    }

    #[test]
    fn narrowing_is_checked_per_value() {
        // Values that fit pass.
        let out = coerce_to(&DataType::Int64, DataType::Int32, vec![Some(5)]).unwrap();
        assert_eq!(out.data_type(), &DataType::Int32);
        let out = coerce_to(&DataType::Int64, DataType::UInt8, vec![Some(255)]).unwrap();
        assert_eq!(out.data_type(), &DataType::UInt8);
        // Values that do not are a typed error naming the value.
        for (from, to, v) in [
            (DataType::Int64, DataType::Int32, 3_000_000_000_i64),
            (DataType::Int64, DataType::UInt8, -1),
            (DataType::Int64, DataType::Float64, (1_i64 << 53) + 1),
            (DataType::Int64, DataType::Float32, (1_i64 << 24) + 1),
        ] {
            let err = coerce_to(&from, to.clone(), vec![Some(1), Some(v)])
                .expect_err("an unrepresentable value must be refused")
                .to_string();
            assert!(
                err.contains("TypeError: InvalidArgumentValue") && err.contains(&v.to_string()),
                "{from} -> {to}: {err}"
            );
        }
    }

    #[test]
    fn a_fractional_float_is_refused_where_an_integer_is_declared() {
        use uni_plugin::traits::scalar::ArgType;
        let declared = ArgType::Primitive(DataType::Int64);
        let ok = coerce_plugin_scalar_arg(
            ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Float64(Some(4.0))),
            Some(&declared),
            1,
            0,
            "t.f",
        )
        .unwrap();
        assert!(matches!(
            ok,
            ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Int64(Some(4)))
        ));
        for value in [2.5_f64, f64::NAN, 1e300] {
            let err = coerce_plugin_scalar_arg(
                ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Float64(Some(value))),
                Some(&declared),
                1,
                0,
                "t.f",
            )
            .expect_err("a value Int64 cannot hold must be refused")
            .to_string();
            assert!(err.contains("InvalidArgumentValue"), "{value}: {err}");
        }
    }

    #[test]
    fn schemaless_values_decode_to_the_declared_type() {
        use uni_plugin::traits::scalar::ArgType;
        let encode = |v: &uni_common::Value| uni_common::cypher_value_codec::encode(v);
        let lb: arrow::array::ArrayRef = Arc::new(arrow::array::LargeBinaryArray::from(vec![
            Some(encode(&uni_common::Value::Int(3)).as_slice()),
            None,
            Some(encode(&uni_common::Value::Float(2.0)).as_slice()),
        ]));
        let declared = ArgType::Primitive(DataType::Int32);
        let out = coerce_plugin_scalar_arg(ColumnarValue::Array(lb), Some(&declared), 3, 0, "t.f")
            .unwrap()
            .to_array(3)
            .unwrap();
        let ints = out
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(
            ints.iter().collect::<Vec<_>>(),
            vec![Some(3), None, Some(2)]
        );

        let frac: arrow::array::ArrayRef =
            Arc::new(arrow::array::LargeBinaryArray::from(vec![Some(
                encode(&uni_common::Value::Float(2.5)).as_slice(),
            )]));
        let err =
            coerce_plugin_scalar_arg(ColumnarValue::Array(frac), Some(&declared), 1, 0, "t.f")
                .expect_err("2.5 is not an integer")
                .to_string();
        assert!(err.contains("InvalidArgumentValue"), "{err}");

        let text: arrow::array::ArrayRef =
            Arc::new(arrow::array::LargeBinaryArray::from(vec![Some(
                encode(&uni_common::Value::String("x".into())).as_slice(),
            )]));
        let err =
            coerce_plugin_scalar_arg(ColumnarValue::Array(text), Some(&declared), 1, 0, "t.f")
                .expect_err("a string is not an integer")
                .to_string();
        assert!(err.contains("InvalidArgumentValue"), "{err}");
    }

    #[test]
    fn string_types_and_null_convert_and_other_types_are_refused() {
        use uni_plugin::traits::scalar::ArgType;
        assert_eq!(
            arg_conversion(&DataType::Utf8, &DataType::Utf8View),
            ArgConversion::Widen
        );
        assert_eq!(
            arg_conversion(&DataType::Utf8, &DataType::LargeUtf8),
            ArgConversion::Widen
        );
        assert_eq!(
            arg_conversion(&DataType::Int64, &DataType::Null),
            ArgConversion::Widen
        );
        for (declared, actual) in [
            (DataType::Int64, DataType::Utf8),
            (DataType::Float64, DataType::Boolean),
            (DataType::Utf8, DataType::Int64),
            (DataType::Boolean, DataType::Int64),
        ] {
            assert_eq!(
                arg_conversion(&declared, &actual),
                ArgConversion::Refused,
                "{actual} -> {declared}"
            );
            let err = check_plugin_scalar_arg_types(
                "t.f",
                &[ArgType::Primitive(declared.clone())],
                std::slice::from_ref(&actual),
            )
            .expect_err("refused at planning")
            .to_string();
            assert!(
                err.contains("InvalidArgumentType") && err.contains("argument 1"),
                "{err}"
            );
        }
        // CypherValue arguments take any type.
        check_plugin_scalar_arg_types("t.f", &[ArgType::CypherValue], &[DataType::Utf8]).unwrap();
    }
}
