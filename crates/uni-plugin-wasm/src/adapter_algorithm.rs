// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Algorithm adapter — a Component Model guest driving GraphCompute kernels.
//!
//! Mirrors the Extism algorithm adapter: the host projects the graph (gated on
//! `GraphCompute` + `HostQuery`), opens a session in the shared registry, invokes
//! the guest's `invoke-algorithm` export with a JSON `{session, graph, args}`
//! blob, then closes the session and assembles the declared `(nodeId, …)` batch.
//! The guest drives the coarse kernels through the imported `host-graph`
//! interface — only handles + scalars cross (proposal §4.5/§4.6). An algorithm
//! whose yields are all `string` returns its one row as JSON instead of emitting.
//
// Rust guideline compliant

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use uni_plugin::QName;
use uni_plugin::errors::FnError;
use uni_plugin::limits::GuestLimits;
use uni_plugin::traits::algorithm::{AlgorithmContext, AlgorithmProvider, AlgorithmSignature};
use uni_plugin_builtin::algorithms::bridge::{
    AlgorithmHostBridge, ProjectionPlan, await_projections, build_projections, projection_error,
};
use uni_plugin_builtin::algorithms::graph_compute::handle::Handle;
use uni_plugin_builtin::algorithms::graph_compute::output::{self, Returned};
use uni_plugin_builtin::algorithms::graph_compute::{
    AlgoSession, Arena, DEFAULT_ARENA_MAX_HANDLES, SharedRegistry, WorkBudget, next_session_epoch,
};

use crate::adapter_common::run_guest;
use crate::loader::AlgorithmPluginInstance;
use crate::pool::WasmInstancePool;

/// `AlgorithmProvider` adapter wrapping a Component Model pool + session registry.
pub struct ComponentAlgorithm {
    pool: Arc<WasmInstancePool<AlgorithmPluginInstance>>,
    limits: Arc<GuestLimits>,
    registry: SharedRegistry,
    qname: QName,
    signature: AlgorithmSignature,
}

impl std::fmt::Debug for ComponentAlgorithm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ComponentAlgorithm")
            .field("qname", &self.qname)
            .finish_non_exhaustive()
    }
}

impl ComponentAlgorithm {
    /// Constructs an algorithm adapter against `pool` and the shared `registry`.
    #[must_use]
    pub fn new(
        pool: Arc<WasmInstancePool<AlgorithmPluginInstance>>,
        limits: Arc<GuestLimits>,
        registry: SharedRegistry,
        qname: QName,
        signature: AlgorithmSignature,
    ) -> Self {
        Self {
            pool,
            limits,
            registry,
            qname,
            signature,
        }
    }
}

fn to_i64(h: Handle) -> i64 {
    #[expect(
        clippy::cast_possible_wrap,
        reason = "opaque handle round-trips bit-exact"
    )]
    let v = h.as_u64() as i64;
    v
}

impl AlgorithmProvider for ComponentAlgorithm {
    fn signature(&self) -> &AlgorithmSignature {
        &self.signature
    }

    fn run(&self, ctx: AlgorithmContext<'_>) -> Result<SendableRecordBatchStream, FnError> {
        let host = ctx
            .host
            .ok_or_else(|| FnError::new(0x800, "wasm algorithm: host unbound"))?;
        let bridge = host
            .as_any()
            .downcast_ref::<AlgorithmHostBridge>()
            .ok_or_else(|| FnError::new(0x801, "wasm algorithm: host is not the bridge"))?;

        let mut json_args: Vec<serde_json::Value> = serde_json::from_str(ctx.config_json)
            .map_err(|e| FnError::new(0x802, format!("wasm algorithm: bad config json: {e}")))?;
        // A trailing projection-config object scopes/weights the graph the guest
        // sees (issue #151) and may pre-declare named `scopes`; strip it before
        // the remaining args reach the guest.
        let plan = ProjectionPlan::take_from_args(&mut json_args)?;
        let projections = build_projections(bridge, &plan);
        let (work_cap, arena_bytes) = bridge.graph_compute_caps();

        let out_schema: SchemaRef = Arc::new(Schema::new(self.signature.output_fields.clone()));
        let schema_for_batch = Arc::clone(&out_schema);
        let output_fields = self.signature.output_fields.clone();
        let registry = Arc::clone(&self.registry);
        let pool = Arc::clone(&self.pool);
        let limits = Arc::clone(&self.limits);
        let qname_str = self.qname.to_string();

        let stream = futures::stream::once(async move {
            let bound = await_projections(projections)
                .await
                .map_err(|e| projection_error("wasm algorithm", e))?;
            let graph = Arc::clone(&bound.primary);
            // Begun after the projection: only the guest is timed.
            let guest = limits.begin().map_err(external)?;

            // An explicit grant is authoritative and may raise the ceiling;
            // otherwise the size-derived default (proposal §9), sized across
            // *every* bound projection — a guest with named scopes can do O(V+E)
            // work on each, so sizing from the primary alone under-budgets it.
            let budget = WorkBudget::resolve(work_cap, bound.total_vertices(), bound.total_edges());
            let mut session = AlgoSession::with_epoch(
                next_session_epoch()
                    .map_err(|e| DataFusionError::Execution(format!("wasm algorithm: {e}")))?,
                budget,
                Arena::new(arena_bytes, DEFAULT_ARENA_MAX_HANDLES),
            )
            .with_deadline(guest.deadline())
            .with_declared_output(&output_fields);
            // The primary binds FIRST: `bind_graph` treats the first bind as the
            // primary projection, which `emit` keys its `nodeId` column to.
            let g = to_i64(session.bind_graph(Arc::clone(&graph)));
            let graphs: serde_json::Map<String, serde_json::Value> = bound
                .named
                .iter()
                .map(|(name, proj)| {
                    (
                        name.clone(),
                        serde_json::Value::from(to_i64(session.bind_graph(Arc::clone(proj)))),
                    )
                })
                .collect();
            let sid = registry.open(session);

            // Wrap the fallible steps so the session is ALWAYS closed after open
            // (no leak of the projected graph), even if input-build/acquire fails.
            let started = std::time::Instant::now();
            let call_result: Result<Vec<u8>, DataFusionError> = (|| {
                // `graphs` is additive: a guest that predates named scopes
                // ignores the key, so no existing manifest needs a change.
                let input = serde_json::to_vec(&serde_json::json!({
                    "session": sid, "graph": g, "args": json_args, "graphs": graphs,
                }))
                .map_err(|e| DataFusionError::Execution(format!("wasm algorithm input: {e}")))?;
                // The guest's failure as the scalar / procedure adapters
                // report it (plugin code kept, reserved code or trap
                // `CODE_GUEST_FAILED`, a limit `CODE_RESOURCE_LIMIT`),
                // carried as the `FnError` itself.
                run_guest(
                    &pool,
                    &guest,
                    &format!("invoke_algorithm `{qname_str}`"),
                    |instance| instance.invoke_algorithm(&qname_str, &input),
                )
                .map_err(external)
            })();

            let closed = registry.close(sid);
            let returned = match call_result {
                Ok(returned) => returned,
                Err(orig) => {
                    // Before anything the guest says: it was told to stop because
                    // the statement was.
                    guest.check_statement().map_err(external)?;
                    // Classify from the closed session: an elapsed deadline is a
                    // typed Timeout outcome and a drained budget a typed Exhausted
                    // one (§5.2). Other faults verbatim.
                    let (spent, budget, crumbs) = closed.as_ref().map_or_else(
                        || (0, 0, Vec::new()),
                        |s| {
                            (
                                s.work_spent_units(),
                                s.work_budget_units(),
                                s.trace_breadcrumbs(),
                            )
                        },
                    );
                    return Err(
                    uni_plugin_builtin::algorithms::graph_compute::error::incomplete_tag_after_guest(
                        &qname_str,
                        guest.timed_out(),
                        spent,
                        budget,
                        started.elapsed().as_millis() as u64,
                        &crumbs,
                    )
                    .map_or(orig, DataFusionError::Execution),
                );
                }
            };
            let mut closed =
                closed.ok_or_else(|| DataFusionError::Execution("session vanished".into()))?;
            let batch = output::finish(&mut closed, &schema_for_batch, &graph, || {
                Returned::from_json(&returned)
            })
            .map_err(output_error)?;
            // What the guest returned is counted with the call.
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

/// A failure to publish what the guest output, as its own [`FnError`].
///
/// Its code, retry hint and cause stay: a limit of the session is still that
/// limit.
fn output_error(mut e: FnError) -> DataFusionError {
    e.message = format!("wasm algorithm emit: {}", e.message);
    external(e)
}
