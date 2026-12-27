// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Algorithm adapter — an Extism guest algorithm driving GraphCompute kernels.
//!
//! ## Wire contract (per qname `q`)
//! - `algo_<q>_invoke` — input is a JSON object `{session, graph, args}`. The
//!   guest drives the coarse kernels via the imported `uni_graph_call` host fn
//!   (referencing `session` on every call) and publishes its per-vertex result
//!   with `emit`. The output bytes are ignored; the host reads the emitted
//!   columns from the session registry (proposal §4.6). An algorithm whose
//!   yields are all `string` emits nothing, and its output bytes are its one
//!   row as JSON: a string, or an object keyed by the yields.
//!
//! The host projects the graph (capability-gated on `GraphCompute` + `HostQuery`
//! via the bridge), opens a session in the shared registry, invokes the guest,
//! then closes the session and assembles the declared `(nodeId, …)` batch.
//
// Rust guideline compliant

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use uni_plugin::QName;
use uni_plugin::errors::FnError;
use uni_plugin::limits::{GuestLimits, GuestRuntime};
use uni_plugin::traits::algorithm::{AlgorithmContext, AlgorithmProvider, AlgorithmSignature};
use uni_plugin_builtin::algorithms::bridge::{
    AlgorithmHostBridge, ProjectionPlan, await_projections, build_projections, projection_error,
};
use uni_plugin_builtin::algorithms::graph_compute::handle::Handle;
use uni_plugin_builtin::algorithms::graph_compute::output::{self, Returned};
use uni_plugin_builtin::algorithms::graph_compute::{
    AlgoSession, Arena, DEFAULT_ARENA_MAX_HANDLES, SharedRegistry, WorkBudget, next_session_epoch,
};

use crate::adapter_common::{call_export, lease, sanitize_qname};
use crate::pool::ExtismInstancePool;

/// Plugin-side algorithm-invoke export name from a qname.
#[must_use]
pub(crate) fn algo_invoke_export_name(qname: &QName) -> String {
    format!("algo_{}_invoke", sanitize_qname(qname))
}

/// `AlgorithmProvider` adapter wrapping an Extism plugin pool + session registry.
pub struct ExtismAlgorithm {
    pool: Arc<ExtismInstancePool<extism::Plugin>>,
    limits: Arc<GuestLimits>,
    registry: SharedRegistry,
    qname: QName,
    invoke_export: String,
    signature: AlgorithmSignature,
}

impl std::fmt::Debug for ExtismAlgorithm {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExtismAlgorithm")
            .field("qname", &self.qname)
            .finish_non_exhaustive()
    }
}

impl ExtismAlgorithm {
    /// Constructs an algorithm adapter against `pool` and the shared `registry`.
    #[must_use]
    pub fn new(
        pool: Arc<ExtismInstancePool<extism::Plugin>>,
        registry: SharedRegistry,
        qname: QName,
        signature: AlgorithmSignature,
    ) -> Self {
        let invoke_export = algo_invoke_export_name(&qname);
        Self {
            limits: GuestLimits::defaults(GuestRuntime::Extism, qname.to_string()),
            pool,
            registry,
            qname,
            invoke_export,
            signature,
        }
    }

    /// Holds the calls of this adapter to `limits`, instead of the defaults of
    /// Extism plugins.
    #[must_use]
    pub fn with_limits(mut self, limits: Arc<GuestLimits>) -> Self {
        self.limits = limits;
        self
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

impl AlgorithmProvider for ExtismAlgorithm {
    fn signature(&self) -> &AlgorithmSignature {
        &self.signature
    }

    fn run(&self, ctx: AlgorithmContext<'_>) -> Result<SendableRecordBatchStream, FnError> {
        let host = ctx
            .host
            .ok_or_else(|| FnError::new(0x800, "extism algorithm: host unbound"))?;
        let bridge = host
            .as_any()
            .downcast_ref::<AlgorithmHostBridge>()
            .ok_or_else(|| FnError::new(0x801, "extism algorithm: host is not the bridge"))?;

        let mut json_args: Vec<serde_json::Value> = serde_json::from_str(ctx.config_json)
            .map_err(|e| FnError::new(0x802, format!("extism algorithm: bad config json: {e}")))?;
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
        let invoke_export = self.invoke_export.clone();
        let qname_str = self.qname.to_string();

        let stream = futures::stream::once(async move {
            let bound = await_projections(projections)
                .await
                .map_err(|e| projection_error("extism algorithm", e))?;
            let graph = Arc::clone(&bound.primary);
            // After the projection: only the guest is timed.
            let (guest, mut leased) = lease(&pool, &limits).map_err(external)?;

            // An explicit grant is authoritative and may raise the ceiling;
            // otherwise the size-derived default (proposal §9), sized across
            // *every* bound projection — a guest with named scopes can do O(V+E)
            // work on each, so sizing from the primary alone under-budgets it.
            let budget = WorkBudget::resolve(work_cap, bound.total_vertices(), bound.total_edges());
            let mut session = AlgoSession::with_epoch(
                next_session_epoch()
                    .map_err(|e| DataFusionError::Execution(format!("extism algorithm: {e}")))?,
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

            // Everything that can fail between open and close is wrapped so the
            // session is ALWAYS closed (no leak of the projected graph into the
            // process-global registry), even if input-build fails.
            let started = std::time::Instant::now();
            let call_result: Result<Vec<u8>, DataFusionError> = (|| {
                // `graphs` is additive: a guest that predates named scopes
                // ignores the key, so no existing manifest needs a change.
                let input = serde_json::to_vec(&serde_json::json!({
                    "session": sid, "graph": g, "args": json_args, "graphs": graphs,
                }))
                .map_err(|e| DataFusionError::Execution(format!("extism algorithm input: {e}")))?;
                // The guest's failure as the scalar / procedure adapters report
                // it (plugin code kept, a limit `CODE_RESOURCE_LIMIT`, anything
                // else `CODE_GUEST_FAILED`), carried as the `FnError` itself.
                call_export(leased.get_mut(), &guest, &invoke_export, &input).map_err(external)
            })();

            // Always close the session (freeing handles) even on guest error.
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
    e.message = format!("extism algorithm emit: {}", e.message);
    external(e)
}
