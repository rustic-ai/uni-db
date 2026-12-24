//! A vertex-centric (Pregel) executor built on the public [`GraphView`].
//!
//! Pregel is shipped as a *library atop [`AlgorithmProvider`]*, not a revived
//! plugin surface kind: a [`VertexProgram`] defines per-vertex `init`/`compute`
//! plus an optional message `combine`, and [`run_pregel`] drives supersteps over
//! a frozen `GraphView`. Concrete first-party programs ([`PageRankProvider`],
//! [`SsspProvider`]) wrap a program as an `AlgorithmProvider`, inheriting the
//! already-wired CALL dispatch and `HostQuery` capability gate.
//!
//! # Model
//!
//! Each vertex owns a `State` and a message inbox. In a superstep every active
//! vertex (or one that received messages) runs [`VertexProgram::compute`], which
//! returns its next state, messages addressed to neighbor slots, and whether it
//! votes to halt. A halted vertex reactivates when a message arrives. Execution
//! stops when no vertex is active and no messages are in flight, or after
//! `max_supersteps`. An optional [`VertexProgram::combine`] folds messages bound
//! for the same target to bound memory.
//
// Rust guideline compliant

use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use datafusion::error::DataFusionError;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use uni_common::core::id::Vid;
use uni_plugin::FnError;
use uni_plugin::traits::algorithm::{
    AlgorithmContext, AlgorithmHost, AlgorithmProvider, AlgorithmSignature, GraphProjectionSpec,
    GraphView,
};

/// The result of one vertex's superstep: its next state, the messages it emits
/// (`(target_slot, message)`), and whether it votes to halt.
#[derive(Debug, Clone)]
pub struct VertexStep<S, M> {
    /// The vertex's state after this superstep.
    pub state: S,
    /// Messages to deliver to neighbor slots next superstep.
    pub messages: Vec<(u32, M)>,
    /// `true` to go inactive until a message reactivates this vertex.
    pub halt: bool,
}

/// A vertex-centric program driven by [`run_pregel`].
pub trait VertexProgram: Send + Sync {
    /// Per-vertex mutable state carried across supersteps.
    type State: Clone + Send;
    /// The message type exchanged between vertices.
    type Message: Clone + Send;

    /// Initial state for `slot`.
    fn init(&self, slot: u32, view: &dyn GraphView) -> Self::State;

    /// Advance one active vertex by one superstep.
    fn compute(
        &self,
        slot: u32,
        state: &Self::State,
        inbox: &[Self::Message],
        superstep: usize,
        view: &dyn GraphView,
    ) -> VertexStep<Self::State, Self::Message>;

    /// Optional associative+commutative combiner folding two messages bound for
    /// the same target into one. `None` (default) keeps messages un-combined.
    fn combine(&self, _a: &Self::Message, _b: &Self::Message) -> Option<Self::Message> {
        None
    }

    /// The scalar output value for a vertex's final state (result column).
    fn output(&self, state: &Self::State) -> f64;

    /// Whether this program is expected to converge by quiescence — every
    /// vertex halting with no messages in flight — rather than by running a
    /// fixed superstep schedule.
    ///
    /// Convergence-style programs (e.g. SSSP) return `true` (the default):
    /// exhausting `max_supersteps` without quiescing means the algorithm did
    /// not converge, which [`run_pregel`] reports as an error instead of
    /// silently truncating (GraphCompute proposal §5.2). Fixed-schedule
    /// programs (e.g. PageRank, which never halts a vertex) return `false`:
    /// reaching the superstep count is their intended, correct stopping point.
    fn converges_by_quiescence(&self) -> bool {
        true
    }
}

/// A convergence-style Pregel program hit `max_supersteps` without quiescing.
///
/// Carries the superstep cap that was exhausted so the caller can surface a
/// precise non-convergence diagnostic (GraphCompute proposal §5.2, error code
/// `0x866` / [`uni_common::GraphComputeIncompleteReason::IterationLimit`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PregelIncomplete {
    /// The `max_supersteps` cap that was reached without reaching quiescence.
    pub supersteps: usize,
}

impl std::fmt::Display for PregelIncomplete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "pregel did not converge within {} supersteps",
            self.supersteps
        )
    }
}

impl PregelIncomplete {
    /// Encodes this non-convergence as a tagged incomplete-diagnostic message.
    ///
    /// A convergence-style Pregel program that exhausts its superstep budget is
    /// an `IterationLimit` outcome (`0x866`); tagging it lets the query API
    /// boundary recover a typed [`uni_common::UniError::GraphComputeIncomplete`]
    /// rather than a plain execution string, unifying Pregel non-convergence
    /// with the coarse-kernel path (proposal §5.2).
    #[must_use]
    fn to_tagged_message(self, algorithm: &str) -> String {
        uni_common::GraphComputeIncomplete {
            reason: uni_common::GraphComputeIncompleteReason::IterationLimit,
            algorithm: algorithm.to_owned(),
            elapsed_ms: 0,
            iterations: self.supersteps as u64,
            work_charged: 0,
            work_budget: 0,
        }
        .to_tagged_message()
    }
}

/// Why [`run_pregel`] has no result.
#[derive(Debug)]
pub enum PregelStopped {
    /// A convergence-style program used up its supersteps.
    Incomplete(PregelIncomplete),
    /// The statement had to stop: its deadline or a cancellation.
    Interrupted(uni_common::UniError),
}

impl PregelStopped {
    fn into_df_error(self, algorithm: &str) -> DataFusionError {
        match self {
            Self::Incomplete(e) => DataFusionError::Execution(e.to_tagged_message(algorithm)),
            Self::Interrupted(e) => DataFusionError::External(Box::new(e)),
        }
    }
}

/// Deliver `msg` into `inbox`, folding via the program's combiner when present.
fn deliver<P: VertexProgram>(program: &P, inbox: &mut Vec<P::Message>, msg: P::Message) {
    // With a combiner an inbox holds at most one (folded) message.
    if let Some(existing) = inbox.pop() {
        match program.combine(&existing, &msg) {
            Some(folded) => inbox.push(folded),
            None => {
                inbox.push(existing);
                inbox.push(msg);
            }
        }
    } else {
        inbox.push(msg);
    }
}

/// Run `program` over `view` for up to `max_supersteps`, returning each vertex's
/// [`VertexProgram::output`] value indexed by slot.
///
/// # Errors
/// Returns [`PregelStopped::Interrupted`] when the statement has to stop, and
/// [`PregelStopped::Incomplete`] when a convergence-style program (one whose
/// [`VertexProgram::converges_by_quiescence`] is `true`) exhausts
/// `max_supersteps` without every vertex halting. This surfaces
/// non-convergence as a hard error rather than silently returning a truncated,
/// unconverged result (GraphCompute proposal §5.2). Fixed-schedule programs
/// (`converges_by_quiescence() == false`) never return the latter.
pub fn run_pregel<P: VertexProgram>(
    program: &P,
    view: &dyn GraphView,
    max_supersteps: usize,
) -> Result<Vec<f64>, PregelStopped> {
    let n = view.vertex_count();
    let mut states: Vec<P::State> = (0..n as u32).map(|s| program.init(s, view)).collect();
    let mut active = vec![true; n];
    let mut inboxes: Vec<Vec<P::Message>> = (0..n).map(|_| Vec::new()).collect();

    // Track whether the loop stopped because the computation reached quiescence
    // (all vertices halted, no messages pending) rather than by exhausting the
    // superstep budget. Only quiescence is a "complete" result for a
    // convergence-style program.
    let mut quiesced = false;
    for superstep in 0..max_supersteps {
        uni_common::statement_limits::check().map_err(PregelStopped::Interrupted)?;
        let mut next_inboxes: Vec<Vec<P::Message>> = (0..n).map(|_| Vec::new()).collect();
        let mut any_work = false;

        for slot in 0..n {
            if !active[slot] && inboxes[slot].is_empty() {
                continue;
            }
            let step = program.compute(slot as u32, &states[slot], &inboxes[slot], superstep, view);
            states[slot] = step.state;
            for (target, msg) in step.messages {
                deliver(program, &mut next_inboxes[target as usize], msg);
            }
            active[slot] = !step.halt;
        }

        // A vertex with pending messages runs next superstep even if it halted.
        for slot in 0..n {
            if !next_inboxes[slot].is_empty() {
                active[slot] = true;
            }
            if active[slot] {
                any_work = true;
            }
        }

        inboxes = next_inboxes;
        if !any_work {
            quiesced = true;
            break;
        }
    }

    // A convergence-style program that ran its full budget without quiescing did
    // not converge: report it instead of truncating silently (§5.2). Fixed
    // schedules (PageRank) opt out via `converges_by_quiescence() == false`, for
    // which reaching `max_supersteps` is the intended stopping point.
    if program.converges_by_quiescence() && !quiesced {
        return Err(PregelStopped::Incomplete(PregelIncomplete {
            supersteps: max_supersteps,
        }));
    }

    Ok((0..n).map(|s| program.output(&states[s])).collect())
}

/// Two-column `(nodeId INT, value FLOAT)` output schema shared by Pregel
/// providers.
fn pregel_output_schema(value_name: &str) -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("nodeId", DataType::Int64, false),
        Field::new(value_name, DataType::Float64, false),
    ]))
}

/// Project a `GraphView` via the host, run `program`, and stream one
/// `(nodeId, value)` row per vertex. Shared by the concrete providers.
fn run_program_to_stream<P: VertexProgram + 'static>(
    host: &dyn AlgorithmHost,
    program: P,
    spec: GraphProjectionSpec,
    max_supersteps: usize,
    out_schema: Arc<Schema>,
    algorithm: &'static str,
) -> Result<SendableRecordBatchStream, FnError> {
    // Obtain the `'static` projection future before the stream so the borrow of
    // `host` does not escape into the returned stream (mirrors reachability).
    let projection = host.project(&spec);
    let schema_for_batch = Arc::clone(&out_schema);

    let stream = futures::stream::once(async move {
        let view = projection
            .await
            .map_err(|e| crate::algorithms::bridge::projection_error("pregel", e))?;
        // Non-convergence surfaces as a typed incomplete outcome (§5.2), not a
        // plain execution error, so a caller can tell "did not converge" apart.
        let values = run_pregel(&program, view.as_ref(), max_supersteps)
            .map_err(|e| e.into_df_error(algorithm))?;

        let mut node_ids: Vec<i64> = Vec::with_capacity(values.len());
        #[allow(
            clippy::cast_possible_wrap,
            reason = "vids fit i64 in practice; Cypher integers are i64"
        )]
        for (slot, _) in values.iter().enumerate() {
            node_ids.push(view.to_vid(slot as u32).as_u64() as i64);
        }
        RecordBatch::try_new(
            schema_for_batch,
            vec![
                Arc::new(Int64Array::from(node_ids)),
                Arc::new(Float64Array::from(values)),
            ],
        )
        .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
    });

    Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, stream)))
}

fn parse_args(config_json: &str) -> Result<Vec<serde_json::Value>, FnError> {
    if config_json.is_empty() {
        Ok(Vec::new())
    } else {
        serde_json::from_str(config_json)
            .map_err(|e| FnError::new(0x821, format!("pregel: config_json parse: {e}")))
    }
}

// ── PageRank ────────────────────────────────────────────────────────────────

/// Default damping factor for PageRank (Brin & Page, 1998).
const PAGERANK_DAMPING: f64 = 0.85;
/// Default iteration count when the caller does not specify one.
const PAGERANK_ITERS: usize = 20;

/// Vertex program for damped PageRank with a summing combiner.
struct PageRankProgram {
    damping: f64,
    vertex_count: usize,
}

impl VertexProgram for PageRankProgram {
    type State = f64;
    type Message = f64;

    fn init(&self, _slot: u32, _view: &dyn GraphView) -> f64 {
        1.0 / self.vertex_count as f64
    }

    fn compute(
        &self,
        slot: u32,
        state: &f64,
        inbox: &[f64],
        superstep: usize,
        view: &dyn GraphView,
    ) -> VertexStep<f64, f64> {
        let rank = if superstep == 0 {
            *state
        } else {
            let sum: f64 = inbox.iter().sum();
            (1.0 - self.damping) / self.vertex_count as f64 + self.damping * sum
        };

        let out_degree = view.out_degree(slot);
        let mut messages = Vec::new();
        if out_degree > 0 {
            let contribution = rank / f64::from(out_degree);
            for &nb in view.out_neighbors(slot) {
                messages.push((nb, contribution));
            }
        }
        // Never self-halts: runs the full fixed iteration budget.
        VertexStep {
            state: rank,
            messages,
            halt: false,
        }
    }

    fn combine(&self, a: &f64, b: &f64) -> Option<f64> {
        Some(a + b)
    }

    fn output(&self, state: &f64) -> f64 {
        *state
    }

    // PageRank never halts a vertex; it runs a fixed iteration schedule, so
    // reaching `max_supersteps` is its intended stopping point, not a
    // non-convergence error (see `run_pregel` / proposal §5.2).
    fn converges_by_quiescence(&self) -> bool {
        false
    }
}

/// First-party `uni.algo.pagerank` provider (Pregel PageRank).
///
/// `CALL uni.algo.pagerank([{nodeLabels, edgeTypes, damping, maxIterations}])`
/// yields `(nodeId INT, rank FLOAT)`.
pub struct PageRankProvider {
    signature: AlgorithmSignature,
}

impl Default for PageRankProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl PageRankProvider {
    /// Construct the provider with its fixed output signature.
    #[must_use]
    pub fn new() -> Self {
        Self {
            signature: AlgorithmSignature {
                output_fields: vec![
                    Field::new("nodeId", DataType::Int64, false),
                    Field::new("rank", DataType::Float64, false),
                ],
                docs: "uni.algo.pagerank([config]) — damped PageRank over a projection".to_owned(),
                df_composable: true,
                ..Default::default()
            },
        }
    }
}

impl std::fmt::Debug for PageRankProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PageRankProvider").finish_non_exhaustive()
    }
}

impl AlgorithmProvider for PageRankProvider {
    fn signature(&self) -> &AlgorithmSignature {
        &self.signature
    }

    fn run(&self, ctx: AlgorithmContext<'_>) -> Result<SendableRecordBatchStream, FnError> {
        let host = ctx
            .host
            .ok_or_else(|| FnError::new(0x820, "pagerank: host unbound"))?;

        let args = parse_args(ctx.config_json)?;
        // PageRank here is unweighted: `weightProperty` is not read, so it is
        // refused as unknown rather than accepted and dropped.
        let (spec, (damping, iters)) = crate::algorithms::bridge::read_provider_config(
            "uni.algo.pagerank",
            args.first(),
            |o| {
                let damping = o
                    .take_in::<f64, _>("damping", 0.0..=1.0)?
                    .unwrap_or(PAGERANK_DAMPING);
                let iters = o
                    .take_in::<usize, _>("maxIterations", 1..)?
                    .unwrap_or(PAGERANK_ITERS);
                Ok((damping, iters))
            },
        )?;

        // vertex_count is not known until projection; defer program build into
        // the stream by projecting first. We build the program with the view's
        // count inside `run_program_to_stream`? — instead, wrap in a tiny shim:
        // project here to learn n, then run. To keep the borrow rules simple we
        // pass the count via a closure-built program.
        let out_schema = pregel_output_schema("rank");
        let projection = host.project(&spec);
        let schema_for_batch = Arc::clone(&out_schema);
        let stream = futures::stream::once(async move {
            let view = projection
                .await
                .map_err(|e| crate::algorithms::bridge::projection_error("pagerank", e))?;
            let program = PageRankProgram {
                damping,
                vertex_count: view.vertex_count().max(1),
            };
            // PageRank is a fixed-schedule program, so this never errors, but
            // handle the `Result` explicitly rather than unwrapping. Tag it for
            // uniformity with the convergence-style providers (§5.2).
            let values = run_pregel(&program, view.as_ref(), iters)
                .map_err(|e| e.into_df_error("uni.algo.pagerank"))?;
            let mut node_ids: Vec<i64> = Vec::with_capacity(values.len());
            #[allow(
                clippy::cast_possible_wrap,
                reason = "vids fit i64 in practice; Cypher integers are i64"
            )]
            for (slot, _) in values.iter().enumerate() {
                node_ids.push(view.to_vid(slot as u32).as_u64() as i64);
            }
            RecordBatch::try_new(
                schema_for_batch,
                vec![
                    Arc::new(Int64Array::from(node_ids)),
                    Arc::new(Float64Array::from(values)),
                ],
            )
            .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, stream)))
    }
}

// ── SSSP (single-source shortest path) ───────────────────────────────────────

/// Default superstep budget for SSSP; a shortest path visits at most `V` hops,
/// so a generous cap avoids infinite loops on pathological weights.
const SSSP_MAX_SUPERSTEPS: usize = 10_000;

/// Vertex program for single-source shortest path with a `min` combiner.
///
/// Uses edge weights when the projection surfaces them (`weightProperty`),
/// otherwise treats every edge as weight `1` (BFS distance).
struct SsspProgram {
    source_vid: u64,
}

impl VertexProgram for SsspProgram {
    type State = f64;
    type Message = f64;

    fn init(&self, slot: u32, view: &dyn GraphView) -> f64 {
        if view.to_slot(Vid::new(self.source_vid)) == Some(slot) {
            0.0
        } else {
            f64::INFINITY
        }
    }

    fn compute(
        &self,
        slot: u32,
        state: &f64,
        inbox: &[f64],
        superstep: usize,
        view: &dyn GraphView,
    ) -> VertexStep<f64, f64> {
        let mut dist = *state;
        for &m in inbox {
            if m < dist {
                dist = m;
            }
        }
        // The source relaxes its edges in superstep 0; others only when improved.
        let improved = dist < *state || (superstep == 0 && dist.is_finite());

        let mut messages = Vec::new();
        if improved {
            let has_weights = view.has_weights();
            for (idx, &nb) in view.out_neighbors(slot).iter().enumerate() {
                let w = if has_weights {
                    view.out_weight(slot, idx)
                } else {
                    1.0
                };
                messages.push((nb, dist + w));
            }
        }
        VertexStep {
            state: dist,
            messages,
            halt: !improved,
        }
    }

    fn combine(&self, a: &f64, b: &f64) -> Option<f64> {
        Some(a.min(*b))
    }

    fn output(&self, state: &f64) -> f64 {
        *state
    }
}

/// First-party `uni.algo.sssp` provider (Pregel single-source shortest path).
///
/// `CALL uni.algo.sssp(sourceVid[, {nodeLabels, edgeTypes, weightProperty}])`
/// yields `(nodeId INT, distance FLOAT)`; unreachable vertices report `+inf`.
pub struct SsspProvider {
    signature: AlgorithmSignature,
}

impl Default for SsspProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl SsspProvider {
    /// Construct the provider with its fixed output signature.
    #[must_use]
    pub fn new() -> Self {
        Self {
            signature: AlgorithmSignature {
                output_fields: vec![
                    Field::new("nodeId", DataType::Int64, false),
                    Field::new("distance", DataType::Float64, false),
                ],
                docs: "uni.algo.sssp(sourceVid[, config]) — single-source shortest path".to_owned(),
                df_composable: true,
                ..Default::default()
            },
        }
    }
}

impl std::fmt::Debug for SsspProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SsspProvider").finish_non_exhaustive()
    }
}

impl AlgorithmProvider for SsspProvider {
    fn signature(&self) -> &AlgorithmSignature {
        &self.signature
    }

    fn run(&self, ctx: AlgorithmContext<'_>) -> Result<SendableRecordBatchStream, FnError> {
        let host = ctx
            .host
            .ok_or_else(|| FnError::new(0x822, "sssp: host unbound"))?;

        let args = parse_args(ctx.config_json)?;
        let source = args
            .first()
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| {
                FnError::new(0x823, "sssp: first argument must be an integer source vid")
            })?;
        let (mut spec, weight_property) =
            crate::algorithms::bridge::read_provider_config("uni.algo.sssp", args.get(1), |o| {
                o.take::<String>("weightProperty")
            })?;
        spec.weight_property = weight_property;

        #[allow(
            clippy::cast_sign_loss,
            reason = "vids are non-negative; a negative arg fails to resolve to a slot"
        )]
        let program = SsspProgram {
            source_vid: source as u64,
        };
        run_program_to_stream(
            host,
            program,
            spec,
            SSSP_MAX_SUPERSTEPS,
            pregel_output_schema("distance"),
            "uni.algo.sssp",
        )
    }
}
