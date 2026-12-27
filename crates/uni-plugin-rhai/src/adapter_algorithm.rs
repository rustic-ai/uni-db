// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Algorithm adapter — a Rhai guest algorithm driving the GraphCompute kernels.
//!
//! A Rhai algorithm exports `fn ${name}(gc, ...args)` where `gc` is an injected
//! [`GcSession`](crate::graph_compute::GcSession). The guest drives the coarse
//! kernels through `gc` and calls `gc.emit(name, handle)` to publish its
//! per-vertex result; the adapter then prepends a `nodeId` column (slot→Vid) and
//! assembles the declared `(nodeId, ...)` output batch. This is the guest
//! authoring path of the GraphCompute proposal (§4.6): no vertex data crosses
//! into the interpreter, only opaque handles.
//!
//! An algorithm whose yields are all `string` emits nothing: it returns its one
//! row, a string or a map keyed by the yields (`graph_compute::output`).
//!
//! The projection is capability-gated on both `GraphCompute` and `HostQuery`
//! (proposal §4.6), and the per-invocation budget / arena caps are installed
//! from the invocation's capabilities, so a runaway guest loop fails closed. The
//! limits of the plugin ([`uni_plugin::limits`]) hold for the script on top.
//!
//! v1 projects the whole graph (all labels / all edge types); a per-algorithm
//! projection spec is a follow-up.
//
// Rust guideline compliant

#![cfg(feature = "rhai-runtime")]

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use rhai::{Dynamic, Scope};
use smol_str::SmolStr;

use uni_common::PluginLimit;
use uni_plugin::errors::FnError;
use uni_plugin::traits::algorithm::{AlgorithmContext, AlgorithmProvider, AlgorithmSignature};
use uni_plugin_builtin::algorithms::bridge::{
    AlgorithmHostBridge, ProjectionPlan, await_projections, build_projections, projection_error,
};
use uni_plugin_builtin::algorithms::graph_compute::output::{self, Returned, ReturnedField};
use uni_plugin_builtin::algorithms::graph_compute::{
    AlgoSession, Arena, DEFAULT_ARENA_MAX_HANDLES, WorkBudget, next_session_epoch,
};

use crate::graph_compute::new_session;
use crate::runtime::{RhaiPluginRuntime, Running, limit_reached, output_bytes, root_error};

/// Per-algorithm Rhai callable adapter driving the GraphCompute kernels.
#[derive(Debug)]
pub struct RhaiAlgorithm {
    runtime: Arc<RhaiPluginRuntime>,
    name: SmolStr,
    signature: AlgorithmSignature,
}

impl RhaiAlgorithm {
    /// Constructs an algorithm adapter binding `name` against the shared runtime.
    #[must_use]
    pub fn new(
        runtime: Arc<RhaiPluginRuntime>,
        name: impl Into<SmolStr>,
        signature: AlgorithmSignature,
    ) -> Self {
        Self {
            runtime,
            name: name.into(),
            signature,
        }
    }
}

fn to_i64(h: uni_plugin_builtin::algorithms::graph_compute::handle::Handle) -> i64 {
    #[expect(
        clippy::cast_possible_wrap,
        reason = "opaque handle round-trips bit-exact"
    )]
    let v = h.as_u64() as i64;
    v
}

impl AlgorithmProvider for RhaiAlgorithm {
    fn signature(&self) -> &AlgorithmSignature {
        &self.signature
    }

    fn run(&self, ctx: AlgorithmContext<'_>) -> Result<SendableRecordBatchStream, FnError> {
        let host = ctx
            .host
            .ok_or_else(|| FnError::new(0x800, "rhai algorithm: host unbound"))?;
        let bridge = host
            .as_any()
            .downcast_ref::<AlgorithmHostBridge>()
            .ok_or_else(|| {
                FnError::new(0x801, "rhai algorithm: host is not the algorithm bridge")
            })?;

        // Convert the positional-JSON CALL args to Rhai Dynamic values; they are
        // passed to the guest after the injected `GcSession`.
        let mut json_args: Vec<serde_json::Value> = serde_json::from_str(ctx.config_json)
            .map_err(|e| FnError::new(0x802, format!("rhai algorithm: bad config json: {e}")))?;
        // A trailing projection-config object scopes/weights the graph the guest
        // sees (issue #151) and may pre-declare named `scopes`; strip it before
        // the remaining args reach the guest.
        let plan = ProjectionPlan::take_from_args(&mut json_args)?;
        let guest_args: Vec<Dynamic> = json_args
            .into_iter()
            .map(|v| {
                rhai::serde::to_dynamic(v)
                    .map_err(|e| FnError::new(0x802, format!("rhai algorithm arg: {e}")))
            })
            .collect::<Result<_, _>>()?;

        // Build the 'static projection futures and read the caps BEFORE the
        // stream so no borrow of `ctx.host` escapes.
        let projections = build_projections(bridge, &plan);
        let (work_cap, arena_bytes) = bridge.graph_compute_caps();

        let out_schema: SchemaRef = Arc::new(Schema::new(self.signature.output_fields.clone()));
        let runtime = Arc::clone(&self.runtime);
        let name = self.name.clone();
        let schema_for_batch = Arc::clone(&out_schema);
        let output_fields = self.signature.output_fields.clone();

        let stream = futures::stream::once(async move {
            let bound = await_projections(projections)
                .await
                .map_err(|e| projection_error("rhai algorithm", e))?;
            let graph = Arc::clone(&bound.primary);
            // Begun after the projection: only the guest is timed.
            let guest = runtime.limits.begin().map_err(external)?;

            // An explicit grant is authoritative and may raise the ceiling;
            // otherwise the size-derived default (proposal §9), sized across
            // *every* bound projection — a guest with named scopes can do O(V+E)
            // work on each, so sizing from the primary alone under-budgets it.
            let budget = WorkBudget::resolve(work_cap, bound.total_vertices(), bound.total_edges());
            let session = Arc::new(parking_lot::Mutex::new(
                AlgoSession::with_epoch(
                    next_session_epoch()
                        .map_err(|e| DataFusionError::Execution(format!("rhai algorithm: {e}")))?,
                    budget,
                    Arena::new(arena_bytes, DEFAULT_ARENA_MAX_HANDLES),
                )
                .with_deadline(guest.deadline())
                .with_declared_output(&output_fields),
            ));
            // The primary binds FIRST: `bind_graph` treats the first bind as the
            // primary projection, which is what `emit` keys its `nodeId` column to.
            let (g, scopes) = {
                let mut s = session.lock();
                let g = s.bind_graph(Arc::clone(&graph));
                let scopes: Vec<(String, i64)> = bound
                    .named
                    .iter()
                    .map(|(name, proj)| (name.clone(), to_i64(s.bind_graph(Arc::clone(proj)))))
                    .collect();
                (g, scopes)
            };
            let gc = new_session(Arc::clone(&session), g, Arc::new(scopes));

            // Drive the guest: `fn name(gc, ...args)`. All O(V+E) work happens in
            // the native kernels the guest calls; the interpreter only loops.
            // Wrap the whole invocation in catch_unwind (proposal §5.4): Rhai
            // does not isolate a panic in a registered host fn, so a defensive
            // kernel panic would otherwise unwind past the engine and crash the
            // query worker. Isolate it into an aborted invocation instead.
            let mut scope = Scope::new();
            let mut call_args: Vec<Dynamic> = Vec::with_capacity(guest_args.len() + 1);
            call_args.push(Dynamic::from(gc));
            call_args.extend(guest_args);
            let engine = Arc::clone(&runtime.engine);
            let ast = Arc::clone(&runtime.ast);
            let fn_name = name.clone();
            let started = std::time::Instant::now();
            let running = Running::enter(&guest);
            let call = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                engine.call_fn::<Dynamic>(&mut scope, &ast, fn_name.as_str(), call_args)
            }));
            drop(running);
            // Before anything the script says: it was told to stop because the
            // statement was.
            guest.check_statement().map_err(external)?;
            let ran = match call {
                // A script may catch the kernels' deadline error and go on.
                Ok(Ok(_)) if guest.timed_out() => Err(None),
                Ok(Ok(value)) => Ok(value),
                Ok(Err(e)) => Err(Some(e)),
                Err(_) => {
                    return Err(DataFusionError::External(Box::new(FnError::new(
                        FnError::CODE_GUEST_FAILED,
                        format!("rhai algorithm `{name}`: kernel panicked (isolated)"),
                    ))));
                }
            };
            let value = match ran {
                Ok(value) => value,
                Err(e) => {
                    // An elapsed deadline is a typed Timeout outcome and a
                    // drained native-work budget a typed Exhausted one (§5.2);
                    // the other limits of the plugin are errors of their own.
                    // Other faults report verbatim.
                    let (spent, budget, crumbs) = {
                        let s = session.lock();
                        (
                            s.work_spent_units(),
                            s.work_budget_units(),
                            s.trace_breadcrumbs(),
                        )
                    };
                    return Err(
                        uni_plugin_builtin::algorithms::graph_compute::error::incomplete_tag_after_guest(
                            name.as_str(),
                            guest.timed_out(),
                            spent,
                            budget,
                            started.elapsed().as_millis() as u64,
                            &crumbs,
                        )
                        .map_or_else(
                            || {
                                external(match &e {
                                    Some(e) => limit_reached(&guest, e)
                                        .unwrap_or_else(|| guest_failure(name.as_str(), e)),
                                    None => guest.limits().exceeded(PluginLimit::CallTimeout),
                                })
                            },
                            DataFusionError::Execution,
                        ),
                    );
                }
            };

            // What the guest emitted, or the record it returned.
            if output::is_record(&output_fields) {
                guest.add_output(output_bytes(&value)).map_err(external)?;
            }
            let batch = output::finish(&mut session.lock(), &schema_for_batch, &graph, || {
                Ok(returned(value))
            })
            .map_err(output_error)?;
            guest
                .add_output(output::emitted_bytes(&batch))
                .map_err(external)?;
            Ok(batch)
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, stream)))
    }
}

/// `e` with its cause, as an error of the stream.
fn external(e: FnError) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// The [`FnError`] for a guest algorithm `name` that failed with `e`.
///
/// Mirrors the WASM loaders: a guest reports its own code by throwing a map
/// `#{code, message, retryable}` (a kernel error a guest lets propagate is
/// thrown the same way, `graph_compute::rt`). A code in the plugin range
/// (`0x100` and above) reaches the caller with the message and retry hint;
/// exhausted operations or a terminated run is
/// [`FnError::CODE_RESOURCE_LIMIT`]; anything else (another thrown value, a
/// reserved code, a script error) is [`FnError::CODE_GUEST_FAILED`].
fn guest_failure(name: &str, e: &rhai::EvalAltResult) -> FnError {
    use rhai::EvalAltResult as E;
    match root_error(e) {
        E::ErrorRuntime(thrown, _) => thrown_failure(name, thrown).unwrap_or_else(|| {
            FnError::new(
                FnError::CODE_GUEST_FAILED,
                format!("rhai algorithm `{name}`: {e}"),
            )
        }),
        E::ErrorTooManyOperations(_) | E::ErrorTerminated(..) => FnError::new(
            FnError::CODE_RESOURCE_LIMIT,
            format!("rhai algorithm `{name}`: {e}"),
        ),
        _ => FnError::new(
            FnError::CODE_GUEST_FAILED,
            format!("rhai algorithm `{name}`: {e}"),
        ),
    }
}

/// The [`FnError`] for a thrown `#{code, message, retryable}` map; `None` for
/// any other thrown value.
fn thrown_failure(name: &str, thrown: &Dynamic) -> Option<FnError> {
    let map = thrown.read_lock::<rhai::Map>()?;
    let code = map.get("code")?.as_int().ok()?;
    let message = map
        .get("message")
        .map_or_else(|| thrown.to_string(), ToString::to_string);
    match u32::try_from(code) {
        Ok(code) if code >= 0x100 => {
            let mut err = FnError::new(code, format!("rhai algorithm `{name}`: {message}"));
            err.retryable = map
                .get("retryable")
                .and_then(|r| r.as_bool().ok())
                .unwrap_or(false);
            Some(err)
        }
        _ => Some(FnError::new(
            FnError::CODE_GUEST_FAILED,
            format!(
                "rhai algorithm `{name}`: threw reserved code {code:#x} (codes below 0x100 \
                 belong to the framework; throw a plugin code of 0x100 or more): {message}"
            ),
        )),
    }
}

/// A failure to publish what the guest output, as its own [`FnError`].
///
/// Its code, retry hint and cause stay: a limit of the session is still that
/// limit.
fn output_error(mut e: FnError) -> DataFusionError {
    e.message = format!("rhai algorithm emit: {}", e.message);
    external(e)
}

/// What a guest function returned, for a record algorithm.
fn returned(value: Dynamic) -> Returned {
    if value.is_string() {
        return Returned::Text(value.into_string().unwrap_or_default());
    }
    let type_name = value.type_name().to_owned();
    match value.try_cast::<rhai::Map>() {
        Some(map) => Returned::Fields(
            map.into_iter()
                .map(|(name, value)| {
                    let value = match value.type_name() {
                        "()" => ReturnedField::Other("null".to_owned()),
                        other => {
                            let other = other.to_owned();
                            value
                                .into_string()
                                .map_or(ReturnedField::Other(other), ReturnedField::Text)
                        }
                    };
                    (name.to_string(), value)
                })
                .collect(),
        ),
        None if type_name == "()" => Returned::Other("nothing".to_owned()),
        None => Returned::Other(type_name),
    }
}
