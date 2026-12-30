// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The per-invocation session and the coarse kernel catalog.
//!
//! An [`AlgoSession`] is created once per CALL. It owns the generational handle
//! table, the native-work budget, the arena cap, and the emit sink, and it holds
//! the projected graph(s) behind handles. It implements [`GraphCompute`], the
//! coarse kernel catalog a guest algorithm drives: every method takes and returns
//! handles plus scalars, so *no vertex data ever crosses the guest boundary* —
//! the guest is a conductor running an `O(iterations)` control loop while native
//! code does all `O(V + E)` work (proposal §4).
//!
//! Every kernel is metered against the [`WorkBudget`] in proportion to the native
//! work it does (proposal §5.1), allocates through the [`Arena`] cap
//! (proposal §5.1), and returns a typed [`FnError`] rather than panicking
//! (proposal §5.4). Pure-functional kernels return a *new* handle and never
//! mutate an input (proposal §4.1 / decision D6).
//!
//! # Scope
//! This ships kernel groups 0–6 and 8 (plumbing, sets, traversal, `spmv`, value
//! maps, reductions, iteration control, and `emit`) — enough to author the F-row
//! algorithms (PageRank/PPR, reachability, WCC, Bellman-Ford, HITS) — plus the
//! stochastic `random_walks` (F-8) with both its egress paths (`walk_visit_counts`
//! for the per-vertex fold and `emit_walks` for the ordered walk sequences that
//! DeepWalk/node2vec training needs), the single-source `neighborhood_overlap` and
//! the bulk `all_pairs_overlap` (C-3, with `emit_pairs` for the per-edge
//! triangle-support / k-truss output shape a `[V]` map cannot express), and
//! `next_bucket` (C-1).
//!
//! # Deferred (native fallback exists)
//! The starred Brandes primitives (`bfs_levels`, `reverse_accumulate`) are the one
//! remaining C-class gap: exact betweenness is authorable today via the native
//! `uni.algo.betweenness` provider (proposal §8), so this is a performance/ergonomic
//! deferral, not a capability loss. The `EdgeFilter` traversal predicate — and the
//! temporal `TimestampLe` / weight-range expansion the §6 differentiators build on
//! it — is also deferred: edge-*type* filtering is covered at projection-build time
//! via `GraphProjectionSpec.edge_types`, but a time- or weight-thresholded `expand`
//! is not yet expressible (proposal §6.2 / §7, "Ongoing differentiators").
//
// Rust guideline compliant

use std::sync::Arc;

use uni_algo::algo::GraphProjection;
use uni_algo::algo::algorithms::{Algorithm, RandomWalk, RandomWalkConfig};
use uni_algo::algo::rng::sample_bernoulli;
use uni_common::core::id::Vid;
use uni_plugin::errors::FnError;

use super::arena::GraphArena;
use super::epoch::EpochLease;
use super::error;
use super::handle::{Handle, HandleKind};
use super::table::HandleTable;
use super::value::{DType, EdgeSet, Origin, PairList, Scalar, Tensor, VertexSet, WalkMatrix};
use super::{Arena, BUDGET_CHECK_CHUNK, WorkBudget};

/// Which adjacency direction a traversal or `spmv` follows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// Follow out-edges (`u -> v`).
    Out,
    /// Follow in-edges (`v -> u`). Requires the reverse adjacency, as `Both`.
    In,
    /// Follow both out- and in-edges (the union). Requires the projection to
    /// carry the reverse adjacency (`includeReverse: true`); a `Both` kernel over
    /// an out-only projection fails loud rather than silently degrading (G5).
    Both,
}

/// Fail-closed guard for [`Direction::In`] and [`Direction::Both`], which read
/// the projection's reverse adjacency. A guest asking for one of them on an
/// out-only projection (one built with `includeReverse: false`) gets a named
/// error, rather than no edges for `In` or an out-only result for `Both` (G5,
/// matching the WS-A no-silent-drop discipline).
fn require_reverse(dir: Direction, graph: &GraphProjection) -> Result<(), FnError> {
    if !matches!(dir, Direction::Out) && !graph.has_reverse() {
        return Err(error::arg_validation(format!(
            "Direction::{dir:?} requires a projection built with includeReverse: true"
        )));
    }
    Ok(())
}

/// A closed, host-evaluated per-vertex value transform (proposal §4.3).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum MapOp {
    /// Normalize the map to unit L1 or L2 norm.
    Normalize(Norm),
    /// Multiply every element by a constant.
    Scale(f64),
    /// Affine transform `a * x + b`.
    AxPlusB(f64, f64),
    /// Reciprocal with the convention `recip(0) = 0` (dangling rows drop out).
    Recip,
    /// Natural logarithm.
    Log,
    /// Square root (`sqrt(x)`; `NaN` for `x < 0`, per f64 semantics). With `Log`
    /// and `Exp` this makes the canonical UCT term `c·√(ln N / n)` composable.
    Sqrt,
    /// Natural exponential (`e^x`), the inverse of [`MapOp::Log`].
    Exp,
    /// Floor (`⌊x⌋`), IEEE `roundToIntegralTowardNegative`.
    ///
    /// Floor, not truncation: `⌊-1.5⌋ = -2`. Matches `f64::floor` on every edge,
    /// so `floor(±0) = ±0`, `floor(±inf) = ±inf`, `floor(NaN) = NaN`, and any
    /// value at or above `2^53` is returned unchanged (it is already integral).
    Floor,
    /// Remainder with the sign of the divisor, for a *scalar* divisor.
    ///
    /// The scalar counterpart of [`EwiseOp::Mod`]; see [`rem_floor`] for the
    /// convention and why it is not composed from [`MapOp::Floor`].
    Mod(f64),
}

/// A vector norm used by [`MapOp::Normalize`] and [`ReduceOp`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Norm {
    /// L1 (sum of absolute values).
    L1,
    /// L2 (Euclidean).
    L2,
}

/// A closed, element-wise combiner over two maps (proposal §4.3).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum EwiseOp {
    /// Element-wise sum.
    Add,
    /// Element-wise product.
    Mul,
    /// Element-wise minimum.
    Min,
    /// Element-wise maximum.
    Max,
    /// `a + coef * b` (the PageRank teleport blend).
    Axpy(f64),
    /// Element-wise quotient with the convention `x / 0 = 0`, mirroring
    /// [`MapOp::Recip`] so dangling (zero-denominator) rows drop out.
    Div,
    /// Element-wise remainder with the sign of the divisor; see [`rem_floor`].
    ///
    /// Deliberately does **not** follow the `x / 0 = 0` convention of its
    /// neighbour [`EwiseOp::Div`] — a zero divisor yields `NaN`. The rationale
    /// is on [`rem_floor`].
    Mod,
}

/// Remainder of `x` and `y` carrying the sign of the divisor.
///
/// This is Python's and NumPy's `%`, not C's `fmod`: `5 mod -3 = -1` and
/// `-5 mod 3 = 1`. Computed as the exact IEEE remainder plus a sign adjust.
///
/// # Why this is a kernel and not a composition
///
/// The textbook identity `x - y * ⌊x / y⌋` holds in ℝ but not in binary64. Once
/// `x / y` exceeds `2^53` the quotient carries no fractional bits, [`MapOp::Floor`]
/// becomes the identity, `y * (x / y)` reconstructs `x`, and the subtraction
/// collapses to `0.0` — silently, and still inside `[0, y)`, so a range assertion
/// on the result cannot catch it. That regime is reached by any unbounded
/// accumulator, and early for a small divisor (`y = 0.001` fails from `x ≈ 1e12`).
/// `fmod` is exact at every magnitude, which is why this delegates to it.
///
/// # Conventions
///
/// A zero divisor yields `NaN`, matching IEEE, Rust's `%`, and NumPy's
/// element-wise `np.mod`. This is a deliberate divergence from the neighbouring
/// [`EwiseOp::Div`] and [`MapOp::Recip`], which map a zero denominator to `0`:
/// those exist because a vertex with zero out-degree *legitimately* has degree 0
/// and should drop out of a normalization. A zero modulus has no such reading —
/// it is a broken parameter — and returning `0` would reproduce exactly the
/// silent zero described above.
///
/// A zero remainder takes the sign of the divisor, so `-0.0 mod 3 = 0.0` and
/// `6 mod -3 = -0.0`, again matching `np.mod`.
///
/// # Examples
///
/// ```
/// use uni_plugin_builtin::algorithms::graph_compute::session::rem_floor;
///
/// assert_eq!(rem_floor(5.0, 3.0), 2.0);
/// assert_eq!(rem_floor(5.0, -3.0), -1.0); // sign follows the divisor
/// assert_eq!(rem_floor(-5.0, 3.0), 1.0);
/// assert!(rem_floor(1.0, 0.0).is_nan()); // not the `x / 0 = 0` convention
///
/// // Exact where `x - y * (x / y).floor()` silently returns 0.0.
/// assert_eq!(rem_floor(2e17, 12.0), 8.0);
/// ```
#[must_use]
pub fn rem_floor(x: f64, y: f64) -> f64 {
    // `x % y` is already NaN when y == 0, so the zero divisor needs no branch.
    let r = x % y;
    if r == 0.0 {
        return 0.0_f64.copysign(y);
    }
    if (r < 0.0) != (y < 0.0) { r + y } else { r }
}

/// A closed reduction over a map, optionally masked (proposal §4.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReduceOp {
    /// Sum of elements.
    Sum,
    /// Minimum element.
    Min,
    /// Maximum element.
    Max,
    /// Count of elements (respecting the mask).
    Count,
    /// L1 norm (sum of absolute values).
    NormL1,
    /// L2 norm (Euclidean).
    NormL2,
}

/// A closed elementwise comparison producing a 0.0/1.0 mask (proposal §4.3).
///
/// Composable from shipped kernels — `set_to_map(map_to_set(axpy(a,b,-1), ..))` —
/// but that costs three passes of the native-work meter and, because
/// `map_to_set` lowers to a set, it cannot produce an `[E]` mask usable by
/// `spmv_masked`. This is the direct form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndpointOp {
    /// The source endpoint's value.
    Src,
    /// The destination endpoint's value.
    Dst,
    /// `x[dst] - x[src]`.
    Sub,
    /// `|x[dst] - x[src]|` — the distance between the endpoints' values, which
    /// is what similarity and bounded-confidence rules threshold on.
    AbsDiff,
    /// `x[src] + x[dst]`.
    Add,
    /// `min(x[src], x[dst])`.
    Min,
    /// `max(x[src], x[dst])`.
    Max,
}

/// An elementwise comparison operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    /// `a > b`.
    Gt,
    /// `a >= b`.
    Ge,
    /// `a < b`.
    Lt,
    /// `a <= b`.
    Le,
    /// `a == b` (exact bit-for-bit f64 equality).
    Eq,
    /// `a != b`.
    Ne,
}

/// A closed predicate lifting a map into a set (proposal §4.3).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Predicate {
    /// Elements equal to zero.
    IsZero,
    /// Elements strictly greater than a threshold.
    Gt(f64),
    /// Elements strictly less than a threshold.
    Lt(f64),
    /// Elements equal to a value.
    Eq(f64),
}

/// A named semiring for [`GraphCompute::spmv`] (proposal §4.3, decision D4).
///
/// The set is closed and curated: an open, guest-supplied semiring would
/// reintroduce the per-element boundary crossing this design eliminates and
/// defeat determinism (proposal §4.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Semiring {
    /// `(lor, land)` — boolean BFS / reachability.
    Reachability,
    /// `(min, plus)` — tropical / shortest path.
    ShortestPath,
    /// `(min, first)` — label / parent propagation.
    Propagate,
    /// `(plus, times)` — PageRank / HITS / eigenvector (and i64 path counting).
    LinearAlgebra,
    /// `(max, min)` — bottleneck / widest path.
    MinMax,
}

/// A neighbourhood-overlap similarity metric (proposal §8, C-3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OverlapMetric {
    /// `|N(u) ∩ N(v)|` — the raw shared-neighbour count.
    ///
    /// On an adjacent pair `(u, v)` this is the edge's triangle *support*, the
    /// basis for triangle counting and k-truss.
    Count,
    /// `|N(u) ∩ N(v)| / |N(u) ∪ N(v)|`.
    Jaccard,
    /// `|N(u) ∩ N(v)| / min(|N(u)|, |N(v)|)`.
    Overlap,
    /// `|N(u) ∩ N(v)| / sqrt(|N(u)| · |N(v)|)`.
    Cosine,
    /// `Σ_{w ∈ N(u) ∩ N(v)} 1 / ln(deg(w))` (Adamic-Adar).
    ///
    /// Weights each shared neighbour by the inverse log of its degree, so a
    /// common neighbour that is a hub contributes less than a rare one. Unbounded
    /// (not a ratio); common neighbours of degree ≤ 1 contribute 0.
    AdamicAdar,
}

/// Which vertex pairs an all-pairs overlap kernel emits (proposal §4.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PairSpec {
    /// Every adjacent undirected pair `(u, v)` with `u < v`.
    ///
    /// This is the per-edge support basis for triangle counting and k-truss:
    /// with [`OverlapMetric::Count`] each pair's value is its triangle support.
    AdjacentPairs,
    /// The `k` adjacent pairs with the highest metric value, ranked descending.
    ///
    /// A bounded top-`k` over the [`PairSpec::AdjacentPairs`] set (lowest
    /// `(src, dst)` breaking value ties), for surfacing the strongest links
    /// without materializing every pair downstream.
    TopKCandidates(u32),
}

/// A per-invocation GraphCompute session: handle table, budget, arena, sink.
///
/// Created once per CALL and dropped when the invocation returns, which frees
/// every handle (proposal §4.1). See the [module docs](self) for the metering
/// and purity contracts.
#[derive(Debug)]
pub struct AlgoSession {
    table: HandleTable,
    budget: WorkBudget,
    arena: Arena,
    /// The first graph bound, used by `emit` for slot→Vid `nodeId` translation.
    primary_graph: Option<Arc<GraphProjection>>,
    /// The handle of [`Self::primary_graph`], so output kernels can check a
    /// value's `Origin` rather than merely its length.
    primary_graph_handle: Option<Handle>,
    /// Graphs produced by `arena_freeze`: `(frozen, source arena, reserved bytes)`.
    ///
    /// `arena_freeze` walks the arena's live slots in order, so slot `i` of the
    /// frozen graph *is* slot `i` of the arena — one index space wearing two
    /// `Origin` variants. Without this the provenance check would reject
    /// aggregating an arena column over the graph frozen from that same arena,
    /// which is the composition that makes a bespoke `arena_spmv` unnecessary.
    frozen_from: Vec<(Handle, Handle, usize)>,
    /// Captured `emit` output: `(column_name, values)` per emitted column.
    emitted: Vec<(String, Vec<f64>)>,
    /// Captured `emit_walks` output: `(walk_id, step, nodeId)` rows, row-major
    /// over walks then steps. A ragged, multi-row sink distinct from `emitted`,
    /// which is strictly `[V]`-shaped (proposal §4.6 `emit_walks`).
    emitted_walks: Vec<(i64, i64, i64)>,
    /// Captured `emit_pairs` output: `(srcId, dstId, value)` per-edge rows — the
    /// all-pairs overlap egress that cannot be a `[V]` map (proposal §4.3 C-3).
    emitted_pairs: Vec<(i64, i64, f64)>,
    /// Optional wall-clock deadline; every metered kernel checks it (§5.2).
    deadline: Option<std::time::Instant>,
    /// Optional declared guest-emitted column names (the host `nodeId` column
    /// excluded). When set, `emit` requires the emitted set to match it exactly
    /// — no missing, extra, or duplicate columns — failing `0x869` otherwise.
    expected_columns: Option<Vec<String>>,
    /// Whether the guest returns one record, so that it may not emit.
    returns_record: bool,
    /// Keeps the epoch of `table` from other sessions while this one lives.
    lease: Option<EpochLease>,
}

impl AlgoSession {
    /// Creates a session with a leased epoch, a work budget, and arena caps.
    ///
    /// The session owns the lease, so no session open at the same time has its
    /// epoch.
    #[must_use]
    pub fn with_epoch(lease: EpochLease, budget: WorkBudget, arena: Arena) -> Self {
        let mut session = Self::new(lease.epoch(), budget, arena);
        session.lease = Some(lease);
        session
    }

    /// Creates a session with a fixed epoch, a work budget, and arena caps.
    ///
    /// Nothing keeps another session from having the same epoch: a session a
    /// guest can reach needs [`AlgoSession::with_epoch`].
    #[must_use]
    pub fn new(epoch: u16, budget: WorkBudget, arena: Arena) -> Self {
        Self {
            table: HandleTable::new(epoch),
            budget,
            arena,
            primary_graph: None,
            primary_graph_handle: None,
            frozen_from: Vec::new(),
            emitted: Vec::new(),
            emitted_walks: Vec::new(),
            emitted_pairs: Vec::new(),
            deadline: None,
            expected_columns: None,
            returns_record: false,
            lease: None,
        }
    }

    /// Sets a wall-clock deadline after which any metered kernel fails with
    /// `Timeout` (`0x867`), distinguishing "too slow" from budget `Exhausted`
    /// and non-convergence `IterationLimit` (proposal §5.2).
    #[must_use]
    pub fn with_deadline(mut self, deadline: Option<std::time::Instant>) -> Self {
        self.set_deadline(deadline);
        self
    }

    /// [`Self::with_deadline`] for a session already shared with its guest.
    pub fn set_deadline(&mut self, deadline: Option<std::time::Instant>) {
        self.deadline = deadline;
    }

    /// Declares the columns the guest is required to `emit` (the host-generated
    /// `nodeId` column excluded), enabling exact-match schema validation.
    ///
    /// Set by the provider/loader adapters from the declared `output_fields`
    /// before the guest runs: `emit` then rejects a guest that omits a declared
    /// column, invents an undeclared one, or repeats one (`0x869`), instead of
    /// silently dropping extras and only catching omissions downstream (§4.6).
    #[must_use]
    pub fn with_expected_columns(mut self, columns: Vec<String>) -> Self {
        self.expected_columns = Some(columns);
        self
    }

    /// Declares the output columns of the guest, from its `output_fields`.
    ///
    /// The guest must emit each per-vertex column
    /// ([`Self::with_expected_columns`]), or, when it returns a record
    /// ([`output::is_record`](super::output::is_record)), nothing.
    #[must_use]
    pub fn with_declared_output(mut self, fields: &[arrow_schema::Field]) -> Self {
        self.returns_record = super::output::is_record(fields);
        self.with_expected_columns(super::guest_emit_columns(fields))
    }

    /// Refuses `kernel` for a guest that returns its output.
    fn refuse_emit_in_record(&self, kernel: &str) -> Result<(), FnError> {
        if self.returns_record {
            return Err(error::emit_schema_mismatch(format!(
                "`{kernel}` outputs rows, and this algorithm declares string yields: it returns \
                 its record"
            )));
        }
        Ok(())
    }

    /// Reserves `bytes` of the session's memory for a column of a returned
    /// record.
    ///
    /// # Errors
    ///
    /// Returns `0x864` when they are more than is left, or than a string
    /// column can hold.
    pub(super) fn reserve_record(&mut self, bytes: usize) -> Result<(), FnError> {
        if i32::try_from(bytes).is_err() {
            return Err(error::arena_cap_exceeded(format!(
                "a returned column of {bytes} bytes is longer than a string can be"
            )));
        }
        self.reserve(bytes)
    }

    /// Binds a pre-built projection into the table, returning its graph handle.
    ///
    /// This is the native/first-party entry point; the capability-gated
    /// `project(spec)` path (which additionally requires `HostQuery`) is wired at
    /// the loader bridge in a later phase (proposal §4.3, §4.6).
    pub fn bind_graph(&mut self, graph: Arc<GraphProjection>) -> Handle {
        let handle = self.table.insert_graph(Arc::clone(&graph));
        if self.primary_graph.is_none() {
            self.primary_graph = Some(graph);
            self.primary_graph_handle = Some(handle);
        }
        handle
    }

    /// Consumes the session's captured `emit` output.
    ///
    /// Prefer [`Self::finish_emitted`] on any path that installed an
    /// expected-columns contract: this accessor does not check it, so a guest
    /// that omitted a declared column would surface far away, as an opaque
    /// Arrow error during batch assembly.
    #[must_use]
    pub fn take_emitted(&mut self) -> Vec<(String, Vec<f64>)> {
        std::mem::take(&mut self.emitted)
    }

    /// Closes the emit contract and consumes the captured output.
    ///
    /// A guest emits one column per call (every loader shim is shaped that way),
    /// so "every declared column is present" is a property of the *session*, not
    /// of any single `emit`. Checking it inside `emit` made a multi-column
    /// declaration unsatisfiable: the first call necessarily lacked its
    /// siblings and failed before capturing anything.
    ///
    /// Call once, after the guest returns and before assembling the batch.
    ///
    /// # Errors
    /// Returns `0x869` naming the first declared column the guest never emitted.
    pub fn finish_emitted(&mut self) -> Result<Vec<(String, Vec<f64>)>, FnError> {
        if let Some(expected) = &self.expected_columns {
            for want in expected {
                if !self.emitted.iter().any(|(name, _)| name == want) {
                    return Err(error::emit_schema_mismatch(format!(
                        "declared output field `{want}` was not emitted"
                    )));
                }
            }
        }
        Ok(std::mem::take(&mut self.emitted))
    }

    /// Consumes the session's captured `emit_walks` output.
    ///
    /// Each row is `(walk_id, step, nodeId)` with `nodeId` already translated to
    /// the external Vid, so the walks provider builds its batch directly.
    #[must_use]
    pub fn take_emitted_walks(&mut self) -> Vec<(i64, i64, i64)> {
        std::mem::take(&mut self.emitted_walks)
    }

    /// Consumes the session's captured `emit_pairs` output.
    ///
    /// Each row is `(srcId, dstId, value)` with the endpoint slots already
    /// translated to external Vids, so the overlap provider builds its batch
    /// directly.
    #[must_use]
    pub fn take_emitted_pairs(&mut self) -> Vec<(i64, i64, f64)> {
        std::mem::take(&mut self.emitted_pairs)
    }

    /// Recent handle resolutions, oldest first, as `epoch:kind:gen:slot`.
    ///
    /// Empty unless `UNI_GC_TRACE` is set. A failing handle resolution already
    /// carries these in its message; this accessor is for callers that want them
    /// without an error.
    #[must_use]
    pub fn trace_breadcrumbs(&self) -> Vec<String> {
        self.table.trace_breadcrumbs()
    }

    /// Returns the work units charged so far (for accounting tests).
    #[must_use]
    pub fn work_spent_units(&self) -> u64 {
        self.budget.spent()
    }

    /// Returns the session's total native-work budget (for incomplete diagnostics).
    #[must_use]
    pub fn work_budget_units(&self) -> u64 {
        self.budget.total()
    }

    /// Returns the count of live handles (for reclaim tests).
    #[must_use]
    pub fn live_handles(&self) -> usize {
        self.table.live_handles()
    }

    /// Returns the arena bytes currently charged to live values (reclaim tests).
    #[must_use]
    pub fn bytes_live(&self) -> usize {
        self.arena.bytes_live()
    }

    /// Rejects two operands from different index spaces, returning the unified one.
    ///
    /// `Untracked` unifies with anything — it means *unknown*, not a third space.
    /// Resolves a frozen-arena graph origin back to the arena it was frozen from.
    ///
    /// Identity for every other origin. This is what lets an `Origin::Arena`
    /// value meet an `Origin::Graph` operand when the graph *is* that arena.
    fn canonical_origin(&self, o: Origin) -> Origin {
        match o {
            Origin::Graph(g) => self
                .frozen_from
                .iter()
                .find(|(frozen, _, _)| *frozen == g)
                .map_or(o, |(_, arena, _)| Origin::Arena(*arena)),
            other => other,
        }
    }

    fn require_compatible_origins(
        &self,
        a: Origin,
        b: Origin,
        kernel: &str,
    ) -> Result<Origin, FnError> {
        let (a, b) = (self.canonical_origin(a), self.canonical_origin(b));
        if a.compatible_with(b) {
            return Ok(a.unify(b));
        }
        Err(error::shape_mismatch(format!(
            "{kernel}: operands come from different index spaces ({a:?} and {b:?}); \
             slot i does not name the same element in both"
        )))
    }

    /// Resolves an optional `exclude` set, checking it against the graph.
    ///
    /// Shared by the three `expand*` kernels. The `exclude` operand is the one
    /// [`GraphCompute::reach_fixpoint`] feeds on every iteration, so a foreign
    /// visited-set silently under-expands the whole traversal rather than
    /// failing once — the reason it is checked as strictly as the frontier.
    ///
    /// # Errors
    /// Returns `0x862` if the set comes from a different index space than `g`.
    fn exclude_set_for(
        &self,
        exclude: Option<Handle>,
        g: Handle,
        kernel: &str,
    ) -> Result<Option<VertexSet>, FnError> {
        match exclude {
            Some(h) => {
                let set = self.table.get_set(h)?;
                self.require_compatible_origins(
                    set.origin(),
                    Origin::Graph(g),
                    &format!("{kernel} exclude"),
                )?;
                Ok(Some(set.clone()))
            }
            None => Ok(None),
        }
    }

    /// Rejects two set operands that do not share a capacity.
    ///
    /// Bitset algebra is only meaningful within one index space, and the
    /// underlying `zip_with` asserts rather than erroring — so without this a
    /// guest could abort the host by combining sets from two differently-sized
    /// graphs, which `bind_graph` and `arena_freeze` both make reachable.
    fn require_same_capacity(a: usize, b: usize, kernel: &str) -> Result<(), FnError> {
        if a == b {
            return Ok(());
        }
        Err(error::shape_mismatch(format!(
            "{kernel}: set capacities differ ({a} vs {b}) — the operands come from \
             different index spaces and cannot be combined"
        )))
    }

    /// Snapshots a tensor handle's values, or `None` if it is not a tensor.
    ///
    /// Used by the conformance probes (and reachable outside `cfg(test)`) to read
    /// a kernel's output back for determinism checks.
    #[must_use]
    pub(crate) fn tensor_snapshot(&self, h: Handle) -> Option<Vec<f64>> {
        self.table.get_tensor(h).ok().map(|t| t.values().to_vec())
    }

    /// Reads a tensor handle's values back out, for differential tests only.
    ///
    /// # Panics
    /// Panics if the handle does not resolve to a tensor.
    #[cfg(test)]
    pub(crate) fn tensor_values_for_test(&self, h: Handle) -> Vec<f64> {
        self.table
            .get_tensor(h)
            .expect("test tensor handle must resolve")
            .values()
            .to_vec()
    }

    /// The vertex count of a bound graph, for differential tests.
    #[cfg(test)]
    pub(crate) fn table_vertex_count_for_test(&self, g: Handle) -> usize {
        self.table
            .get_graph(g)
            .expect("test graph handle must resolve")
            .vertex_count()
    }

    /// Reads an edge mask's member indices (ascending), for differential tests.
    ///
    /// # Panics
    /// Panics if the handle does not resolve to an edge mask.
    #[cfg(test)]
    pub(crate) fn edge_set_members_for_test(&self, h: Handle) -> Vec<u32> {
        self.table
            .get_edge_set(h)
            .expect("test edge-mask handle must resolve")
            .iter()
            .collect()
    }

    /// Reads a vertex set's member slots (ascending), for differential tests.
    ///
    /// # Panics
    /// Panics if the handle does not resolve to a vertex set.
    #[cfg(test)]
    pub(crate) fn set_members_for_test(&self, h: Handle) -> Vec<u32> {
        self.table
            .get_set(h)
            .expect("test vertex-set handle must resolve")
            .iter()
            .collect()
    }

    /// Translates a slot to its external Vid via the primary graph's `IdMap`.
    fn slot_to_vid(&self, slot: u32) -> Vid {
        self.primary_graph
            .as_ref()
            .expect("emit/arg kernels require a bound graph")
            .to_vid(slot)
    }

    /// Translates a slot to a Vid **in the space the value came from**.
    ///
    /// [`Self::slot_to_vid`] always reads the primary projection, so a value
    /// derived from a second graph was silently labelled with the primary's
    /// Vids — right-looking ids, wrong vertices, no error. Kernels that egress
    /// vertex ids resolve through the value's own `Origin` instead.
    ///
    /// # Errors
    /// Returns `0x862` when the origin names no bound graph.
    fn projection_of(&self, origin: Origin) -> Result<Arc<GraphProjection>, FnError> {
        match origin {
            Origin::Graph(h) => Ok(Arc::clone(self.table.get_graph(h)?)),
            Origin::Untracked => {
                Ok(Arc::clone(self.primary_graph.as_ref().ok_or_else(
                    || error::shape_mismatch("no bound graph to key vertex ids to"),
                )?))
            }
            Origin::Arena(_) => Err(error::shape_mismatch(
                "this kernel egresses vertex ids, but the value is keyed to arena \
                 slots, which are not any projection's vertices",
            )),
        }
    }

    /// Reads a value's index space, whatever kind of value it is.
    ///
    /// # Errors
    /// Returns a typed error if the handle does not resolve, or names a kind that
    /// carries no index space (a graph or an arena handle).
    fn origin_of(&self, h: Handle) -> Result<Origin, FnError> {
        match h.kind() {
            Some(HandleKind::Tensor) => Ok(self.table.get_tensor(h)?.origin()),
            Some(HandleKind::VertexSet) => Ok(self.table.get_set(h)?.origin()),
            Some(HandleKind::EdgeSet) => Ok(self.table.get_edge_set(h)?.origin()),
            Some(HandleKind::Walks) => Ok(self.table.get_walks(h)?.origin()),
            Some(HandleKind::Pairs) => Ok(self.table.get_pairs(h)?.origin()),
            _ => Err(error::kind_mismatch("a value carrying an index space")),
        }
    }

    fn slot_to_vid_in(&self, slot: u32, origin: Origin) -> Result<Vid, FnError> {
        match origin {
            Origin::Graph(h) => Ok(self.table.get_graph(h)?.to_vid(slot)),
            // A value with no known space can only mean the primary projection;
            // that is the pre-provenance behaviour and stays correct for it.
            Origin::Untracked => Ok(self.slot_to_vid(slot)),
            Origin::Arena(_) => Err(error::shape_mismatch(
                "this kernel egresses vertex ids, but the value is keyed to arena \
                 slots, which are not any projection's vertices",
            )),
        }
    }

    /// Charges `units` of native work, mapping exhaustion to error `0x865`.
    ///
    /// Also enforces the wall-clock deadline (§5.2): since every metered kernel
    /// funnels through here, a per-kernel deadline check bounds a slow guest even
    /// when it stays within its native-work budget, surfacing `Timeout` (0x867).
    fn charge(&mut self, units: u64) -> Result<(), FnError> {
        if self
            .deadline
            .is_some_and(|d| std::time::Instant::now() >= d)
        {
            return Err(error::timeout());
        }
        self.budget
            .try_charge(units)
            .map_err(|e| error::budget_exhausted(e.to_string()))
    }

    /// Reserves `bytes` in the arena, mapping a breach to error `0x864`.
    fn reserve(&mut self, bytes: usize) -> Result<(), FnError> {
        self.arena
            .try_alloc(bytes)
            .map_err(|e| error::arena_cap_exceeded(e.to_string()))
    }

    /// Charges the arena and inserts a tensor, returning its handle.
    fn alloc_tensor(&mut self, tensor: Tensor, origin: Origin) -> Result<Handle, FnError> {
        self.reserve(tensor.heap_bytes())?;
        Ok(self.table.insert_tensor(tensor.with_origin(origin)))
    }

    /// Charges the arena and inserts a vertex set, returning its handle.
    fn alloc_set(&mut self, set: VertexSet, origin: Origin) -> Result<Handle, FnError> {
        self.reserve(set.heap_bytes())?;
        Ok(self.table.insert_set(set.with_origin(origin)))
    }

    /// Charges the arena and inserts an edge mask, returning its handle.
    fn alloc_edge_set(&mut self, set: EdgeSet, origin: Origin) -> Result<Handle, FnError> {
        self.reserve(set.heap_bytes())?;
        Ok(self.table.insert_edge_set(set.with_origin(origin)))
    }

    /// Charges the arena and inserts a walk batch, returning its handle.
    fn alloc_walks(&mut self, walks: WalkMatrix, origin: Origin) -> Result<Handle, FnError> {
        self.reserve(walks.heap_bytes())?;
        Ok(self.table.insert_walks(walks.with_origin(origin)))
    }

    /// Charges the arena and inserts a pair list, returning its handle.
    fn alloc_pairs(&mut self, pairs: PairList, origin: Origin) -> Result<Handle, FnError> {
        self.reserve(pairs.heap_bytes())?;
        Ok(self.table.insert_pairs(pairs.with_origin(origin)))
    }
}

/// The coarse graph kernel catalog driven by a guest algorithm.
///
/// See the [module docs](self) for the metering, purity, and error contracts
/// every implementation must honor. This is the `graph-compute@1` slice, kernel
/// groups 0–6 and 8 (proposal §4.3).
pub trait GraphCompute {
    /// Returns the vertex count of a graph handle.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] if the handle does not resolve to a graph.
    fn vertex_count(&self, g: Handle) -> Result<u64, FnError>;

    /// Returns the edge count of a graph handle.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] if the handle does not resolve to a graph.
    fn edge_count(&self, g: Handle) -> Result<u64, FnError>;

    /// Group 0: builds a `[V]` map of each vertex's degree in `dir`.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn degrees(&mut self, g: Handle, dir: Direction) -> Result<Handle, FnError>;

    /// Group 0: builds a `[V]` map where each vertex holds its own slot id.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn vertex_ids(&mut self, g: Handle) -> Result<Handle, FnError>;

    /// Group 0: element-wise combine of two maps under `op`.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle, a length mismatch, or an
    /// exhausted budget/arena.
    fn ewise(&mut self, a: Handle, b: Handle, op: EwiseOp) -> Result<Handle, FnError>;

    /// The native-work budget this invocation started with.
    ///
    /// `min(10_000 * (|V| + |E| + 1), 1_000_000_000)` by default; a
    /// `GraphComputeWork` capability grant *replaces* that value rather than
    /// raising it.
    ///
    /// # Errors
    /// Never fails; the `Result` keeps the kernel signature uniform.
    fn work_budget(&self) -> Result<f64, FnError>;

    /// Native-work units charged so far in this invocation.
    ///
    /// # Errors
    /// Never fails; the `Result` keeps the kernel signature uniform.
    fn work_spent(&self) -> Result<f64, FnError>;

    /// Native-work units still available before the invocation is aborted.
    ///
    /// Reading it is free — these three accessors charge nothing, so polling
    /// cannot itself exhaust the budget.
    ///
    /// Branching on this makes a kernel's *result* depend on the capability
    /// grant, so the same program under two grants may return different answers.
    /// That does not break the determinism contract, which is per-configuration,
    /// but it does forfeit cross-grant reproducibility — for sizing work ahead of
    /// time, compute the budget from `|V|` and `|E|` instead.
    ///
    /// # Errors
    /// Never fails; the `Result` keeps the kernel signature uniform.
    fn work_remaining(&self) -> Result<f64, FnError>;

    /// Group 0: elementwise comparison, yielding 1.0 where it holds else 0.0.
    ///
    /// Shape- and provenance-preserving, so an `[E]` comparison yields an `[E]`
    /// mask that `map_to_set` lowers to an `EdgeSet`. NaN compares false under
    /// every operator except `Ne`, matching IEEE semantics.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle, mismatched shape or index
    /// space, an i64 operand, or an exhausted budget/arena.
    fn compare(&mut self, a: Handle, b: Handle, op: CmpOp) -> Result<Handle, FnError>;

    /// Group 0: piecewise-linear table lookup — the System Dynamics `interp`.
    ///
    /// Maps each element of `x` through the curve defined by the breakpoints
    /// `(xs[i], ys[i])`, interpolating linearly between them and **clamping**
    /// outside the range (`x < xs[0]` yields `ys[0]`, `x > xs[last]` yields
    /// `ys[last]`). That is the Vensim/Stella `WITH LOOKUP` convention, and it is
    /// what makes a table function safe to evaluate on an unbounded state
    /// variable.
    ///
    /// This *is* composable from shipped kernels — a per-segment ramp gated on
    /// `compare`, summed — but the composition costs roughly 14 passes over `[V]`
    /// per segment, so a ten-point table runs ~126x the work of this one pass.
    /// The work meter charges all of it, which is what makes the native kernel
    /// worth its catalog slot rather than a published recipe alone.
    ///
    /// Shape- and provenance-preserving: an `[E]` input yields an `[E]` result.
    /// Charges `O(V)` (the per-element breakpoint search is logarithmic).
    ///
    /// # Errors
    /// `0x862` for an i64 input; `0x86E` if fewer than two breakpoints are given,
    /// if `xs` and `ys` differ in length, if any value is NaN, or if `xs` is not
    /// strictly increasing — naming the index where the ordering breaks.
    fn interp(&mut self, x: Handle, xs: &[f64], ys: &[f64]) -> Result<Handle, FnError>;

    /// Group 0: gathers a `[V]` node value onto edges, yielding `[E]`.
    ///
    /// The bridge from node quantities to edge quantities. Comparing edge
    /// *properties* was always possible, but nothing brought node values onto
    /// edges — so a predicate over the two endpoints of an edge, which is what
    /// interaction rules are made of, could not be expressed at all.
    ///
    /// `op` selects what lands on each edge, in CSR out-edge order:
    /// - `"src"` / `"dst"` — the value at that endpoint,
    /// - `"sub"` — `x[dst] - x[src]`, the signed difference,
    /// - `"absdiff"` — `|x[dst] - x[src]`|,
    /// - `"add"` / `"min"` / `"max"` — the corresponding combination.
    ///
    /// With this the rest composes from shipped kernels: bounded-confidence
    /// opinion dynamics is `edge_from_nodes(g, op, "absdiff")` compared against
    /// epsilon, lowered by `map_to_set`, and fed to `spmv_masked`.
    ///
    /// Charges `O(E)`. The result is `[E]`-shaped and keyed to `g`.
    ///
    /// # Errors
    /// `0x862` if `x` is not a `[V]` f64 map matching the graph; `0x86E` for an
    /// unknown `op`.
    fn edge_from_nodes(&mut self, g: Handle, x: Handle, op: EndpointOp) -> Result<Handle, FnError>;

    /// Group 0: lifts a set into a map, assigning `value` to set members.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn set_to_map(&mut self, s: Handle, value: Scalar) -> Result<Handle, FnError>;

    /// Group 0: lowers a map into the set of vertices satisfying `pred`.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn map_to_set(&mut self, m: Handle, pred: Predicate) -> Result<Handle, FnError>;

    /// Group 0: frees a handle and reclaims its arena bytes.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a stale, forged, or cross-session handle.
    fn free(&mut self, h: Handle) -> Result<(), FnError>;

    /// Group 1: builds a frontier set from external `seeds` (Vids).
    ///
    /// # Errors
    /// Returns `0x868` if a seed is not present in the projection (fail closed,
    /// not skip), or a typed [`FnError`] on a bad handle or exhausted resources.
    fn frontier(&mut self, g: Handle, seeds: &[Vid]) -> Result<Handle, FnError>;

    /// Group 1: set union.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn set_union(&mut self, a: Handle, b: Handle) -> Result<Handle, FnError>;

    /// Group 1: set difference `a \ b`.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn set_diff(&mut self, a: Handle, b: Handle) -> Result<Handle, FnError>;

    /// Group 1: set intersection.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn set_intersect(&mut self, a: Handle, b: Handle) -> Result<Handle, FnError>;

    /// Group 1: cardinality of a set.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] if the handle does not resolve to a set.
    fn set_len(&self, s: Handle) -> Result<u64, FnError>;

    /// Group 1: whether a set is empty.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] if the handle does not resolve to a set.
    fn is_empty(&self, s: Handle) -> Result<bool, FnError>;

    /// Group 2: expands a frontier one hop, optionally excluding a visited mask.
    ///
    /// Direction-agnostic to the guest and charged Σ frontier degree, checked in
    /// chunks so a celebrity super-node cannot blow past the budget (§5.1).
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn expand(
        &mut self,
        g: Handle,
        frontier: Handle,
        dir: Direction,
        exclude: Option<Handle>,
    ) -> Result<Handle, FnError>;

    /// BFS-to-fixpoint: the set of every vertex reachable from `seeds` along
    /// `dir` edges, as one native call.
    ///
    /// Internally runs the correct O(V+E) *delta-frontier* loop — each hop
    /// expands only the newly-discovered frontier, with the running `visited`
    /// set as the `exclude` — so a guest cannot accidentally write the O(V·E)
    /// version that re-expands all of `visited` every round (G6). Equivalent to
    /// the first-party `reachable_set` composed loop, collapsed into a kernel.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle, an unmapped seed, or an
    /// exhausted budget.
    fn reach_fixpoint(
        &mut self,
        g: Handle,
        seeds: &[Vid],
        dir: Direction,
    ) -> Result<Handle, FnError>;

    /// Group 3: sparse mat-vec of a map under a named semiring.
    ///
    /// Charges nnz (the edge count). `mask`, when present, restricts the output
    /// to masked positions (fused, not a separate materialize-then-filter).
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle, a non-tensor `vec`, or an
    /// exhausted budget/arena.
    fn spmv(
        &mut self,
        g: Handle,
        vec: Handle,
        sr: Semiring,
        dir: Direction,
        mask: Option<Handle>,
    ) -> Result<Handle, FnError>;

    /// Group 4: builds a `[V]` map of zeros.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn zero_map(&mut self, g: Handle, ty: DType) -> Result<Handle, FnError>;

    /// Group 4: returns a *new* map with `value` scattered onto `frontier`.
    ///
    /// Pure: the input map is unchanged (proposal §4.1).
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn scatter(&mut self, map: Handle, frontier: Handle, value: Scalar) -> Result<Handle, FnError>;

    /// Group 4: applies a closed per-vertex transform, returning a new map.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn map_apply(&mut self, map: Handle, op: MapOp) -> Result<Handle, FnError>;

    /// Group 5: reduces a map to a scalar, optionally over a mask.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle.
    fn reduce(
        &mut self,
        map: Handle,
        op: ReduceOp,
        mask: Option<Handle>,
    ) -> Result<Scalar, FnError>;

    /// Group 5: returns the `(Vid, value)` of the extreme element (lowest-slot tie).
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an empty map.
    fn arg_extreme(&mut self, map: Handle, want_max: bool) -> Result<(Vid, Scalar), FnError>;

    /// Group 5: returns the top-`k` `(Vid, value)` pairs, highest first.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle.
    fn topk(&mut self, map: Handle, k: u32) -> Result<Vec<(Vid, Scalar)>, FnError>;

    /// Group 6: the L1 distance between two maps (a convergence test).
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or a length mismatch.
    fn l1_diff(&mut self, a: Handle, b: Handle) -> Result<f64, FnError>;

    /// Group 8: emits per-vertex columns into the session result sink.
    ///
    /// Host-terminal: the guest never receives a `RecordBatch` back. The host
    /// later prepends a `nodeId` column via slot→Vid translation (§4.3).
    ///
    /// # Errors
    /// Returns `0x869` if a column is not a `[V]` map, or a typed [`FnError`] on
    /// a bad handle.
    fn emit(&mut self, cols: &[(&str, Handle)]) -> Result<(), FnError>;

    /// Group 7 (F-8): samples `walks_per_node` random walks of length
    /// `walk_length` from each seed (all vertices when `seeds` is empty).
    ///
    /// `p`/`q` are the node2vec return/in-out bias (both `1.0` = uniform); `seed`
    /// makes the sampling deterministic. Returns a [`HandleKind::Walks`] handle.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle, an unmapped seed, a negative
    /// edge weight, or exhausted resources.
    #[allow(clippy::too_many_arguments, reason = "mirrors RandomWalkConfig fields")]
    fn random_walks(
        &mut self,
        g: Handle,
        walk_length: usize,
        walks_per_node: usize,
        seeds: &[Vid],
        p: f64,
        q: f64,
        seed: u64,
    ) -> Result<Handle, FnError>;

    /// Group 7 (S): draws a `Bernoulli(prob[v])` mask over a `[V]` tensor.
    ///
    /// Each vertex slot `v` is included with probability `prob[v]`, drawn from the
    /// reproducible counter-hash stream `counter_hash(seed, iter, v)` (proposal
    /// §8). The draw for a slot depends only on `(seed, iter, v)`, so the result
    /// is bitwise-identical across runs, partitions, and thread counts, and
    /// invariant under slot permutation (tests S-1/S-2). Advancing `iter` yields a
    /// fresh, decorrelated mask — the per-iteration edge/vertex masks a
    /// Monte-Carlo reliability or percolation loop needs. Returns a
    /// [`HandleKind::VertexSet`] mask; charges `|V|` work in budget chunks.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle (not a `[V]` `f64` tensor) or an
    /// exhausted budget/arena.
    fn sample(&mut self, prob: Handle, seed: u64, iter: u64) -> Result<Handle, FnError>;

    /// Group 9 (Mode A, A-1): builds a `[E]` per-edge tensor of out-edge weights.
    ///
    /// Element `e` (CSR out-edge order) holds the weight of edge `e`, or `1.0` for
    /// every edge on an unweighted projection. The natural source for a per-edge
    /// probability/availability tensor the stochastic kernels sample (proposal
    /// §5). Returns a [`Shape::E`](super::value::Shape::E) tensor.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn edge_weights(&mut self, g: Handle) -> Result<Handle, FnError>;

    /// Group 9 (issue #151): builds a `[E]` per-edge tensor of the named edge
    /// property, materialized at projection time (CSR out-edge order). Distinct
    /// from [`edge_weights`](Self::edge_weights), which reads the traversal-weight
    /// column (defaulting to `1.0`); a missing property value here is `NaN`.
    ///
    /// # Errors
    /// Returns `0x86E` if the projection was not built with this edge property
    /// (add it to `edgeProperties`), or a typed [`FnError`] on a bad handle or an
    /// exhausted budget/arena.
    fn edge_property(&mut self, g: Handle, name: &str) -> Result<Handle, FnError>;

    /// Group 9 (issue #151): builds a `[V]` per-vertex tensor of the named vertex
    /// property, materialized at projection time (vertex-slot order). A missing
    /// property value is `NaN`.
    ///
    /// # Errors
    /// Returns `0x86E` if the projection was not built with this vertex property
    /// (add it to `nodeProperties`), or a typed [`FnError`] on a bad handle or an
    /// exhausted budget/arena.
    fn node_property(&mut self, g: Handle, name: &str) -> Result<Handle, FnError>;

    /// Group 9 (Mode A): the full edge mask — every edge of `g` active.
    ///
    /// The identity mask for masked traversal (equivalent to the unmasked kernel)
    /// and the starting point a guest narrows by `sample_edges` or set ops.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn edges_all(&mut self, g: Handle) -> Result<Handle, FnError>;

    /// Group 9 (Mode A, A-4): reduces `values` grouped by `groups`, deterministically.
    ///
    /// Both are `[V]` maps of equal length; `groups[v]` is `v`'s group label (a
    /// component/label tensor, e.g. WCC labels). Returns a `[V]` map where each
    /// vertex holds its **group's total** — the group sum broadcast back to its
    /// members. The per-group summation uses the determinism-owning accumulator
    /// ([`deterministic_sum`](uni_algo::algo::reduce::deterministic_sum)), so the
    /// result is **bitwise-identical regardless of vertex order or partitioning**
    /// (proposal §6/§8 — the segmented-reduce determinism contract that stock
    /// partitioned `SUM` cannot meet; test A-4). f64-only.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle, an `i64` operand, or a
    /// length mismatch, or an exhausted budget/arena.
    fn segmented_reduce(&mut self, values: Handle, groups: Handle) -> Result<Handle, FnError>;

    /// Group 9 (Mode A, S over `[E]`): draws a `Bernoulli(prob[e])` edge mask.
    ///
    /// The per-edge analogue of [`sample`](GraphCompute::sample): edge `e` is
    /// active with probability `prob[e]`, drawn from the reproducible counter-hash
    /// stream `counter_hash(seed, iter, e)` (proposal §8). This is the per-iteration
    /// random edge subset a Monte-Carlo reliability / percolation loop needs.
    /// Returns a [`HandleKind::EdgeSet`] mask.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle (not a `[E]` `f64` tensor) or an
    /// exhausted budget/arena.
    fn sample_edges(&mut self, prob: Handle, seed: u64, iter: u64) -> Result<Handle, FnError>;

    /// Undirected variant of [`sample_edges`](GraphCompute::sample_edges): both
    /// half-edges of an undirected pair (`u->v` and `v->u`) share **one**
    /// Bernoulli draw, keyed on the canonical unordered endpoint pair
    /// `(min(u,v), max(u,v))` recomputed from the CSR — so an undirected link is
    /// up or down *as a unit* (G5). Takes the graph handle `g` (unlike
    /// `sample_edges`) to reach the CSR. With symmetric per-edge probabilities
    /// the two halves fire together; the key collides on parallel edges
    /// (multigraph). Returns a [`HandleKind::EdgeSet`] mask.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle (not a `[E]` `f64` tensor) or an
    /// exhausted budget/arena.
    fn sample_edges_undirected(
        &mut self,
        g: Handle,
        prob: Handle,
        seed: u64,
        iter: u64,
    ) -> Result<Handle, FnError>;

    /// Group 9 (Mode A): cardinality of an edge mask.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] if the handle does not resolve to an edge mask.
    fn edge_set_len(&self, m: Handle) -> Result<u64, FnError>;

    /// Group 9 (Mode A, F-11): edges whose `[E]` value lies in the window `[lo, hi]`.
    ///
    /// Thresholds a per-edge tensor (e.g. edge timestamps or weights) into an edge
    /// mask — the deterministic (non-stochastic) counterpart of `sample_edges`.
    /// Used for temporal edge-window masks: a time-respecting traversal expands
    /// over `edge_mask_window(times, t, t)` for each event time `t` (proposal §5;
    /// F-11 temporal reachability). Returns a
    /// [`HandleKind::EdgeSet`] mask.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle (not a `[E]` `f64` tensor) or an
    /// exhausted budget/arena.
    fn edge_mask_window(&mut self, edge_vals: Handle, lo: f64, hi: f64) -> Result<Handle, FnError>;

    /// Group 9 (Mode A): intersection of two edge masks (`a ∩ b`).
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn edge_intersect(&mut self, a: Handle, b: Handle) -> Result<Handle, FnError>;

    /// Group 9 (Mode A): union of two edge masks (`a ∪ b`).
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget/arena.
    fn edge_union(&mut self, a: Handle, b: Handle) -> Result<Handle, FnError>;

    /// Group 9 (Mode A, A-2): expands a frontier one hop over the masked edges.
    ///
    /// The edge-masked analogue of [`expand`](GraphCompute::expand): only out-edges
    /// whose CSR index is set in `edge_mask` are followed, so the result is exactly
    /// the one-hop image over the subgraph containing precisely the masked edges
    /// (proposal §5; the key A-2 equivalence). Restricted to
    /// [`Direction::Out`] — the edge mask is defined on the out-CSR, so an
    /// `In`-direction mask is ill-defined and rejected with `0x86E`.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle, an `In` direction, or an
    /// exhausted budget/arena.
    fn expand_masked(
        &mut self,
        g: Handle,
        frontier: Handle,
        dir: Direction,
        exclude: Option<Handle>,
        edge_mask: Handle,
    ) -> Result<Handle, FnError>;

    /// Fused frontier-scoped sampled expansion: for each out-edge of the current
    /// `frontier`, draw a Bernoulli with the edge's `prob` and keep the target if
    /// it fires (and is not `exclude`d).
    ///
    /// This fuses `sample_edges` + `expand_masked` but draws **only the current
    /// frontier's out-edges** — an O(|frontier out-edges|) percolation step
    /// instead of the O(E) eager whole-graph draw a guest gets from
    /// `sample_edges` (G7). The per-edge Bernoulli is keyed identically to
    /// `sample_edges` (by global out-edge index), so a fused percolation is
    /// bit-identical to the composed `sample_edges` + `expand_masked` it
    /// replaces. Out-direction only, matching `expand_masked`.
    ///
    /// # Errors
    /// `0x86E` for a non-`Out` direction; `0x862` if `prob` is not an `f64` `[E]`
    /// tensor; a typed [`FnError`] on a bad handle or exhausted budget.
    #[expect(
        clippy::too_many_arguments,
        reason = "traversal-kernel arity mirrors the wire op"
    )]
    fn expand_sampled(
        &mut self,
        g: Handle,
        frontier: Handle,
        dir: Direction,
        exclude: Option<Handle>,
        prob: Handle,
        seed: u64,
        iter: u64,
    ) -> Result<Handle, FnError>;

    /// Group 9 (Mode A, A-3): `spmv` restricted to the masked edges.
    ///
    /// The edge-masked analogue of [`spmv`](GraphCompute::spmv): only out-edges set
    /// in `edge_mask` contribute, so the result equals the same semiring `spmv` on
    /// the masked subgraph. Restricted to [`Direction::Out`] for the same reason as
    /// [`expand_masked`](GraphCompute::expand_masked).
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle, an `In` direction, a shape
    /// mismatch, or an exhausted budget/arena.
    fn spmv_masked(
        &mut self,
        g: Handle,
        vec: Handle,
        sr: Semiring,
        edge_mask: Handle,
    ) -> Result<Handle, FnError>;

    /// Group 7 (F-8): folds a walks handle into a per-vertex visit-count map.
    ///
    /// `counts[v]` is the number of times slot `v` appears across all walks — the
    /// co-occurrence basis for DeepWalk/node2vec and an emittable `[V]` map.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or exhausted resources.
    fn walk_visit_counts(&mut self, walks: Handle, g: Handle) -> Result<Handle, FnError>;

    /// Re-keys a `[V]` value into another projection's index space, **verified**.
    ///
    /// Named scopes make it useful to combine a value computed over one
    /// projection with one computed over another — comparing two edge layers over
    /// the same vertices is the motivating case. The index-space checks forbid
    /// that outright, and rightly: slot `i` usually names different vertices in
    /// two projections, and a wrong answer there is silent.
    ///
    /// This is the explicit escape hatch, and it is not a cast. It walks both
    /// slot→Vid maps and only succeeds when the projections agree vertex for
    /// vertex; otherwise it names the first slot where they diverge. So the claim
    /// "these two projections describe the same vertices" becomes checked at the
    /// point a guest relies on it, rather than assumed.
    ///
    /// Accepts `[V]` tensors and vertex sets. `[E]` values are rejected: CSR edge
    /// order is a property of one projection's topology and has no cross-graph
    /// meaning even when the vertices correspond.
    ///
    /// Charges `O(V)` for the comparison.
    ///
    /// # Errors
    /// Returns `0x862` if the value is `[E]`-shaped or of a kind with no vertex
    /// keying, if the vertex counts differ, or if any slot maps to a different
    /// Vid in the two projections. Returns `0x86E` if the value is already keyed
    /// to `g` — a caller mistake worth naming rather than silently accepting,
    /// since it usually means the wrong handle was passed.
    fn rekey(&mut self, value: Handle, g: Handle) -> Result<Handle, FnError>;

    /// Group 8 (egress): emits each walk as `(walk_id, step, nodeId)` rows.
    ///
    /// Host-terminal, like [`emit`](GraphCompute::emit): the guest never receives
    /// a `RecordBatch` back. Unlike `emit`, the result is a ragged, multi-row
    /// table (one row per step across all walks), so it captures the actual walk
    /// *sequences* — the skip-gram basis DeepWalk/node2vec training needs, which
    /// the lossy `walk_visit_counts` fold discards (proposal §4.6 `emit_walks`).
    /// Slots are translated to external Vids in-kernel.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget.
    fn emit_walks(&mut self, walks: Handle) -> Result<(), FnError>;

    /// Starred (C-3): the per-vertex neighbourhood-overlap similarity to `source`.
    ///
    /// `overlap[v]` is the chosen [`OverlapMetric`] between the undirected
    /// neighbourhoods of `source` and `v` (0 for `v = source`). One bulk kernel
    /// over sorted adjacency; returns an emittable `[V]` map.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle, an unmapped source, or
    /// exhausted resources.
    fn neighborhood_overlap(
        &mut self,
        g: Handle,
        source: Vid,
        metric: OverlapMetric,
    ) -> Result<Handle, FnError>;

    /// Starred (C-3): bulk overlap over vertex *pairs* — the k-truss basis.
    ///
    /// Computes the chosen [`OverlapMetric`] for the pairs named by `spec` in one
    /// native pass and returns a [`HandleKind::Pairs`] handle. With
    /// [`PairSpec::AdjacentPairs`] + [`OverlapMetric::Count`] each pair's value is
    /// its triangle support — the per-edge output shape a `[V]` map cannot express
    /// (proposal §4.3 starred `neighborhood_overlap` / `PairSpec`).
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or exhausted resources.
    fn all_pairs_overlap(
        &mut self,
        g: Handle,
        spec: PairSpec,
        metric: OverlapMetric,
    ) -> Result<Handle, FnError>;

    /// Group 8 (egress): emits a pair list as `(srcId, dstId, value)` rows.
    ///
    /// Host-terminal, translating endpoint slots to external Vids in-kernel. The
    /// per-edge counterpart to [`emit`](GraphCompute::emit) (proposal §4.3 C-3).
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or an exhausted budget.
    fn emit_pairs(&mut self, pairs: Handle) -> Result<(), FnError>;

    /// Starred (C-1): the Δ-stepping frontier — vertices whose distance lies in
    /// `[bucket · delta, (bucket + 1) · delta)`.
    ///
    /// A bucket primitive over a distance `[V]` map (e.g. from Bellman-Ford):
    /// returns the vertex set for the next bucket to relax. Infinite distances
    /// never fall in a finite bucket.
    ///
    /// # Errors
    /// Returns a typed [`FnError`] on a bad handle or exhausted resources.
    fn next_bucket(&mut self, dist: Handle, delta: f64, bucket: u32) -> Result<Handle, FnError>;
}

impl GraphCompute for AlgoSession {
    fn vertex_count(&self, g: Handle) -> Result<u64, FnError> {
        Ok(self.table.get_graph(g)?.vertex_count() as u64)
    }

    fn edge_count(&self, g: Handle) -> Result<u64, FnError> {
        Ok(self.table.get_graph(g)?.edge_count() as u64)
    }

    fn degrees(&mut self, g: Handle, dir: Direction) -> Result<Handle, FnError> {
        let graph = Arc::clone(self.table.get_graph(g)?);
        require_reverse(dir, &graph)?;
        let n = graph.vertex_count();
        self.charge(n as u64)?;
        let values: Vec<f64> = (0..n as u32)
            .map(|s| match dir {
                Direction::Out => f64::from(graph.out_degree(s)),
                Direction::In => f64::from(graph.in_degree(s)),
                Direction::Both => f64::from(graph.out_degree(s)) + f64::from(graph.in_degree(s)),
            })
            .collect();
        self.alloc_tensor(Tensor::from_f64(values), Origin::Graph(g))
    }

    fn vertex_ids(&mut self, g: Handle) -> Result<Handle, FnError> {
        let graph = Arc::clone(self.table.get_graph(g)?);
        let n = graph.vertex_count();
        self.charge(n as u64)?;
        // Each vertex holds its own slot id (WCC min-label init). Slot ids fit
        // exactly in f64 below 2^53 (see value.rs dtype note).
        let values: Vec<f64> = (0..n).map(|s| s as f64).collect();
        self.alloc_tensor(Tensor::from_f64_typed(values, DType::U32), Origin::Graph(g))
    }

    fn ewise(&mut self, a: Handle, b: Handle, op: EwiseOp) -> Result<Handle, FnError> {
        let ta = self.table.get_tensor(a)?;
        let tb = self.table.get_tensor(b)?;
        // Shape, not just length. A `[V]` map and an `[E]` tensor of coincidentally
        // equal length (any graph where |V| == |E|, e.g. a cycle) used to combine
        // silently into arithmetic over two different index spaces.
        if ta.shape() != tb.shape() {
            return Err(error::shape_mismatch(format!(
                "ewise requires two tensors of the same shape, got {:?} and {:?}",
                ta.shape(),
                tb.shape()
            )));
        }
        if ta.len() != tb.len() {
            return Err(error::shape_mismatch(
                "ewise requires two maps of equal length",
            ));
        }
        if ta.is_i64() || tb.is_i64() {
            return Err(error::shape_mismatch("ewise requires f64 maps"));
        }
        // Provenance, not just shape. Slot `i` names a different vertex in each
        // projection, so two same-length maps from different graphs are not
        // comparable even when both are `[V]`.
        if !ta.origin().compatible_with(tb.origin()) {
            return Err(error::shape_mismatch(format!(
                "ewise operands come from different index spaces ({:?} and {:?}); \
                 slot i does not name the same element in both",
                ta.origin(),
                tb.origin()
            )));
        }
        let origin = ta.origin().unify(tb.origin());
        let shape = ta.shape();
        let n = ta.len();
        let (xa, xb) = (ta.values(), tb.values());
        let out: Vec<f64> = (0..n)
            .map(|i| {
                let (x, y) = (xa[i], xb[i]);
                match op {
                    EwiseOp::Add => x + y,
                    EwiseOp::Mul => x * y,
                    EwiseOp::Min => x.min(y),
                    EwiseOp::Max => x.max(y),
                    EwiseOp::Axpy(coef) => x + coef * y,
                    // x / 0 = 0, mirroring MapOp::Recip's dangling-row convention.
                    EwiseOp::Div => {
                        if y == 0.0 {
                            0.0
                        } else {
                            x / y
                        }
                    }
                    // Deliberately NOT the `x / 0 = 0` convention above; see
                    // `rem_floor` for why a zero modulus yields NaN instead.
                    EwiseOp::Mod => rem_floor(x, y),
                }
            })
            .collect();
        self.charge(n as u64)?;
        // Shape-preserving, like `map_apply`: validating the shape on the way in
        // and collapsing it to `[V]` on the way out would leave an `[E]` result
        // that every edge consumer rejects.
        self.alloc_tensor(Tensor::from_f64_shaped(out, shape), origin)
    }

    fn work_budget(&self) -> Result<f64, FnError> {
        #[expect(
            clippy::cast_precision_loss,
            reason = "budgets are far below f64's exact-integer range"
        )]
        Ok(self.budget.total() as f64)
    }

    fn work_spent(&self) -> Result<f64, FnError> {
        #[expect(
            clippy::cast_precision_loss,
            reason = "budgets are far below f64's exact-integer range"
        )]
        Ok(self.budget.spent() as f64)
    }

    fn work_remaining(&self) -> Result<f64, FnError> {
        #[expect(
            clippy::cast_precision_loss,
            reason = "budgets are far below f64's exact-integer range"
        )]
        Ok(self.budget.remaining() as f64)
    }

    fn edge_from_nodes(&mut self, g: Handle, x: Handle, op: EndpointOp) -> Result<Handle, FnError> {
        self.require_compatible_origins(
            self.table.get_tensor(x)?.origin(),
            Origin::Graph(g),
            "edge_from_nodes",
        )?;
        let graph = Arc::clone(self.table.get_graph(g)?);
        let n = graph.vertex_count();
        let t = self.table.get_tensor(x)?;
        if t.is_i64() {
            return Err(error::shape_mismatch(
                "edge_from_nodes requires an f64 [V] map",
            ));
        }
        if t.is_edge_shaped() || t.len() != n {
            return Err(error::shape_mismatch(format!(
                "edge_from_nodes gathers node values onto edges, so it needs a [V] map \
                 of {n} elements, got {}",
                t.len()
            )));
        }
        let vals = t.values().to_vec();
        let e = graph.edge_count();
        self.charge(e as u64)?;

        // CSR out-edge order, which is the index space every [E] value uses.
        let mut out = vec![0.0f64; e];
        for u in 0..n as u32 {
            let base = graph.out_edge_start(u);
            for (k, &v) in graph.out_neighbors(u).iter().enumerate() {
                let (a, b) = (vals[u as usize], vals[v as usize]);
                out[base + k] = match op {
                    EndpointOp::Src => a,
                    EndpointOp::Dst => b,
                    EndpointOp::Sub => b - a,
                    EndpointOp::AbsDiff => (b - a).abs(),
                    EndpointOp::Add => a + b,
                    EndpointOp::Min => a.min(b),
                    EndpointOp::Max => a.max(b),
                };
            }
        }
        self.alloc_tensor(Tensor::from_f64_edge(out), Origin::Graph(g))
    }

    fn interp(&mut self, x: Handle, xs: &[f64], ys: &[f64]) -> Result<Handle, FnError> {
        if xs.len() < 2 {
            return Err(error::arg_validation(format!(
                "interp needs at least two breakpoints to define a curve, got {}",
                xs.len()
            )));
        }
        if xs.len() != ys.len() {
            return Err(error::arg_validation(format!(
                "interp: {} x-breakpoints but {} y-breakpoints",
                xs.len(),
                ys.len()
            )));
        }
        if let Some(i) = xs.iter().chain(ys).position(|v| v.is_nan()) {
            return Err(error::arg_validation(format!(
                "interp: breakpoint {i} is NaN, which has no position on the curve"
            )));
        }
        // Strictly increasing, not merely sorted: a repeated x would make the
        // segment slope infinite, and the caller almost certainly meant a step.
        if let Some(i) = (1..xs.len()).find(|&i| xs[i] <= xs[i - 1]) {
            return Err(error::arg_validation(format!(
                "interp: x-breakpoints must strictly increase, but xs[{}] = {} is not \
                 greater than xs[{}] = {}",
                i,
                xs[i],
                i - 1,
                xs[i - 1]
            )));
        }
        let t = self.table.get_tensor(x)?;
        if t.is_i64() {
            return Err(error::shape_mismatch(
                "interp requires an f64 map; an integer curve is not meaningful",
            ));
        }
        let (shape, origin) = (t.shape(), t.origin());
        let src = t.values().to_vec();
        self.charge(src.len() as u64)?;

        let out: Vec<f64> = src
            .iter()
            .map(|&v| {
                if v.is_nan() {
                    return f64::NAN;
                }
                // Clamp outside the table, which is the whole point of the
                // convention: a state variable that wanders past the last
                // breakpoint saturates rather than extrapolating to nonsense.
                if v <= xs[0] {
                    return ys[0];
                }
                if v >= xs[xs.len() - 1] {
                    return ys[ys.len() - 1];
                }
                // `partition_point` is the binary search; `i` is the first
                // breakpoint strictly greater than `v`, so the segment is i-1..i
                // and both indices are in range given the clamps above.
                let i = xs.partition_point(|&b| b <= v);
                let (x0, x1) = (xs[i - 1], xs[i]);
                let (y0, y1) = (ys[i - 1], ys[i]);
                y0 + (v - x0) * (y1 - y0) / (x1 - x0)
            })
            .collect();
        self.alloc_tensor(Tensor::from_f64_shaped(out, shape), origin)
    }

    fn compare(&mut self, a: Handle, b: Handle, op: CmpOp) -> Result<Handle, FnError> {
        let ta = self.table.get_tensor(a)?;
        let tb = self.table.get_tensor(b)?;
        if ta.shape() != tb.shape() {
            return Err(error::shape_mismatch(format!(
                "compare requires two tensors of the same shape, got {:?} and {:?}",
                ta.shape(),
                tb.shape()
            )));
        }
        if !ta.origin().compatible_with(tb.origin()) {
            return Err(error::shape_mismatch(
                "compare operands come from different index spaces",
            ));
        }
        if ta.len() != tb.len() {
            return Err(error::shape_mismatch(
                "compare requires two maps of equal length",
            ));
        }
        if ta.is_i64() || tb.is_i64() {
            return Err(error::shape_mismatch("compare requires f64 maps"));
        }
        let origin = ta.origin().unify(tb.origin());
        let shape = ta.shape();
        let n = ta.len();
        // Charged before the loop, as admission control — `spmv`'s discipline
        // rather than `ewise`'s charge-after-compute.
        self.charge(n as u64)?;
        let ta = self.table.get_tensor(a)?;
        let tb = self.table.get_tensor(b)?;
        let out: Vec<f64> = ta
            .values()
            .iter()
            .zip(tb.values().iter())
            .map(|(&x, &y)| {
                let hit = match op {
                    CmpOp::Gt => x > y,
                    CmpOp::Ge => x >= y,
                    CmpOp::Lt => x < y,
                    CmpOp::Le => x <= y,
                    CmpOp::Eq => x == y,
                    CmpOp::Ne => x != y,
                };
                f64::from(u8::from(hit))
            })
            .collect();
        self.alloc_tensor(Tensor::from_f64_shaped(out, shape), origin)
    }

    fn set_to_map(&mut self, s: Handle, value: Scalar) -> Result<Handle, FnError> {
        let set = self.table.get_set(s)?;
        let origin = set.origin();
        let n = set.capacity();
        let v = value.as_f64();
        let mut out = vec![0.0; n];
        for slot in set.iter() {
            out[slot as usize] = v;
        }
        self.charge(n as u64)?;
        self.alloc_tensor(Tensor::from_f64(out), origin)
    }

    fn map_to_set(&mut self, m: Handle, pred: Predicate) -> Result<Handle, FnError> {
        let t = self.table.get_tensor(m)?;
        if t.is_i64() {
            return Err(error::shape_mismatch("map_to_set requires an f64 map"));
        }
        let n = t.len();
        let origin = t.origin();
        let edge_shaped = t.is_edge_shaped();
        let hits: Vec<u32> = t
            .values()
            .iter()
            .enumerate()
            .filter(|&(_, &x)| match pred {
                Predicate::IsZero => x == 0.0,
                Predicate::Gt(k) => x > k,
                Predicate::Lt(k) => x < k,
                Predicate::Eq(k) => x == k,
            })
            .map(|(i, _)| {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "index bounded by tensor length which fits u32"
                )]
                let idx = i as u32;
                idx
            })
            .collect();
        self.charge(n as u64)?;
        // Shape-polymorphic: an `[E]` tensor lowers to an `EdgeSet`, which is
        // what `spmv_masked` / `expand_masked` consume. Always allocating a
        // `VertexSet` left an edge threshold dead-ending in a wrong-kind handle,
        // the one genuinely composition-blocked case behind the comparison ask.
        if edge_shaped {
            let mut mask = EdgeSet::with_capacity(n);
            for idx in hits {
                mask.insert(idx);
            }
            return self.alloc_edge_set(mask, origin);
        }
        let mut set = VertexSet::with_capacity(n);
        for idx in hits {
            set.insert(idx);
        }
        self.alloc_set(set, origin)
    }

    fn free(&mut self, h: Handle) -> Result<(), FnError> {
        // A *bound* graph is never counted against the arena — it shares an `Arc`
        // and is not `try_alloc`-ed — so freeing one must not decrement the live
        // handle counter, or a bind/free loop would drive the count below zero
        // and breach the cap.
        //
        // A *frozen* graph is the exception: `arena_freeze` builds a projection
        // and reserves it. Under the blanket rule every freeze leaked a handle
        // slot and its bytes for the life of the CALL, so a grow/freeze loop —
        // the natural shape for a per-tick simulation — aborted with `0x864` for
        // no reason the guest could see. Releasing the entry here also bounds
        // `frozen_from`, which `canonical_origin` scans on every origin check.
        let is_graph = h.kind() == Some(HandleKind::Graph);
        let frozen_bytes = self
            .frozen_from
            .iter()
            .position(|(frozen, _, _)| *frozen == h)
            .map(|i| self.frozen_from.swap_remove(i).2);
        let bytes = self.table.free(h)?;
        match frozen_bytes {
            Some(reserved) => self.arena.free(reserved),
            None if !is_graph => self.arena.free(bytes),
            None => {}
        }
        Ok(())
    }

    fn frontier(&mut self, g: Handle, seeds: &[Vid]) -> Result<Handle, FnError> {
        let graph = Arc::clone(self.table.get_graph(g)?);
        let mut set = VertexSet::with_capacity(graph.vertex_count());
        for &vid in seeds {
            // Fail closed: a seed absent from the projection is an error, not a
            // silent skip (proposal §4.3).
            let slot = graph
                .to_slot(vid)
                .ok_or_else(|| error::seed_not_in_projection(vid.as_u64()))?;
            set.insert(slot);
        }
        self.charge(seeds.len() as u64)?;
        self.alloc_set(set, Origin::Graph(g))
    }

    fn set_union(&mut self, a: Handle, b: Handle) -> Result<Handle, FnError> {
        // Set algebra is bitwise over equal-capacity word arrays, and the
        // underlying `zip_with` *asserts* on a mismatch. Its doc comment says
        // sets from one session always share the projection vertex count —
        // which stopped being true once a session could bind more than one
        // graph, making that assert reachable from guest input.
        Self::require_same_capacity(
            self.table.get_set(a)?.capacity(),
            self.table.get_set(b)?.capacity(),
            "set_union",
        )?;
        let origin = self.require_compatible_origins(
            self.table.get_set(a)?.origin(),
            self.table.get_set(b)?.origin(),
            "set_union",
        )?;
        let out = self.table.get_set(a)?.union(self.table.get_set(b)?);
        self.charge(out.capacity() as u64 / 64 + 1)?;
        self.alloc_set(out, origin)
    }

    fn set_diff(&mut self, a: Handle, b: Handle) -> Result<Handle, FnError> {
        // Set algebra is bitwise over equal-capacity word arrays, and the
        // underlying `zip_with` *asserts* on a mismatch. Its doc comment says
        // sets from one session always share the projection vertex count —
        // which stopped being true once a session could bind more than one
        // graph, making that assert reachable from guest input.
        Self::require_same_capacity(
            self.table.get_set(a)?.capacity(),
            self.table.get_set(b)?.capacity(),
            "set_diff",
        )?;
        let origin = self.require_compatible_origins(
            self.table.get_set(a)?.origin(),
            self.table.get_set(b)?.origin(),
            "set_diff",
        )?;
        let out = self.table.get_set(a)?.difference(self.table.get_set(b)?);
        self.charge(out.capacity() as u64 / 64 + 1)?;
        self.alloc_set(out, origin)
    }

    fn set_intersect(&mut self, a: Handle, b: Handle) -> Result<Handle, FnError> {
        // Set algebra is bitwise over equal-capacity word arrays, and the
        // underlying `zip_with` *asserts* on a mismatch. Its doc comment says
        // sets from one session always share the projection vertex count —
        // which stopped being true once a session could bind more than one
        // graph, making that assert reachable from guest input.
        Self::require_same_capacity(
            self.table.get_set(a)?.capacity(),
            self.table.get_set(b)?.capacity(),
            "set_intersect",
        )?;
        let origin = self.require_compatible_origins(
            self.table.get_set(a)?.origin(),
            self.table.get_set(b)?.origin(),
            "set_intersect",
        )?;
        let out = self.table.get_set(a)?.intersect(self.table.get_set(b)?);
        self.charge(out.capacity() as u64 / 64 + 1)?;
        self.alloc_set(out, origin)
    }

    fn set_len(&self, s: Handle) -> Result<u64, FnError> {
        Ok(self.table.get_set(s)?.len() as u64)
    }

    fn is_empty(&self, s: Handle) -> Result<bool, FnError> {
        Ok(self.table.get_set(s)?.is_empty())
    }

    fn expand(
        &mut self,
        g: Handle,
        frontier: Handle,
        dir: Direction,
        exclude: Option<Handle>,
    ) -> Result<Handle, FnError> {
        self.require_compatible_origins(
            self.table.get_set(frontier)?.origin(),
            Origin::Graph(g),
            "expand",
        )?;
        let graph = Arc::clone(self.table.get_graph(g)?);
        require_reverse(dir, &graph)?;
        let front = self.table.get_set(frontier)?.clone();
        let excl = self.exclude_set_for(exclude, g, "expand")?;
        let mut out = VertexSet::with_capacity(graph.vertex_count());
        // Charge Σ frontier degree, checked every BUDGET_CHECK_CHUNK edges so a
        // single super-node expansion cannot overshoot by more than one chunk.
        let mut since_check: u64 = 0;
        for u in front.iter() {
            // `Both` unions out+in neighbors without allocating (empty slice on
            // the unused side); `Out`/`In` keep their exact single-slice walk.
            let out_n: &[u32] = if matches!(dir, Direction::Out | Direction::Both) {
                graph.out_neighbors(u)
            } else {
                &[]
            };
            let in_n: &[u32] = if matches!(dir, Direction::In | Direction::Both) {
                graph.in_neighbors(u)
            } else {
                &[]
            };
            for &v in out_n.iter().chain(in_n) {
                if excl.as_ref().is_none_or(|e| !e.contains(v)) {
                    out.insert(v);
                }
                since_check += 1;
                if since_check >= BUDGET_CHECK_CHUNK {
                    self.charge(since_check)?;
                    since_check = 0;
                }
            }
        }
        self.charge(since_check)?;
        self.alloc_set(out, Origin::Graph(g))
    }

    fn reach_fixpoint(
        &mut self,
        g: Handle,
        seeds: &[Vid],
        dir: Direction,
    ) -> Result<Handle, FnError> {
        // The correct O(V+E) delta-frontier loop (mirrors first_party::
        // reachable_set): expand only the newly-discovered frontier each hop,
        // with the running `visited` set as the exclude. `expand`/`set_union`
        // charge the per-hop work, so no extra metering is needed here.
        let mut visited = self.frontier(g, seeds)?;
        let mut frontier = self.frontier(g, seeds)?;
        loop {
            let next = self.expand(g, frontier, dir, Some(visited))?;
            self.free(frontier)?;
            if self.is_empty(next)? {
                self.free(next)?;
                break;
            }
            let grown = self.set_union(visited, next)?;
            self.free(visited)?;
            visited = grown;
            frontier = next;
        }
        Ok(visited)
    }

    fn spmv(
        &mut self,
        g: Handle,
        vec: Handle,
        sr: Semiring,
        dir: Direction,
        mask: Option<Handle>,
    ) -> Result<Handle, FnError> {
        self.require_compatible_origins(
            self.table.get_tensor(vec)?.origin(),
            Origin::Graph(g),
            "spmv",
        )?;
        let graph = Arc::clone(self.table.get_graph(g)?);
        require_reverse(dir, &graph)?;
        let n = graph.vertex_count();
        let input = self.table.get_tensor(vec)?;
        if input.len() != n {
            return Err(error::shape_mismatch(
                "spmv input must be a [V] map matching the graph",
            ));
        }
        let is_i64 = input.is_i64();
        // The exact-integer path counts walks; only the LinearAlgebra semiring
        // (plus-times over the counting monoid) has an integer meaning. The
        // tropical/boolean semirings are f64-only (proposal §4.2 / F-9).
        if is_i64 && !matches!(sr, Semiring::LinearAlgebra) {
            return Err(error::shape_mismatch(
                "i64 spmv supports only the LinearAlgebra semiring (path counting)",
            ));
        }
        // Capture the source values now, releasing the table's immutable borrow
        // before `charge` takes `&mut self`.
        let src_i64: Option<Vec<i64>> = input.values_i64().map(<[i64]>::to_vec);
        let src_f64: Option<Vec<f64>> = if is_i64 {
            None
        } else {
            Some(input.values().to_vec())
        };
        let mask_set = match mask {
            Some(h) => {
                self.require_compatible_origins(
                    self.table.get_set(h)?.origin(),
                    Origin::Graph(g),
                    "spmv mask",
                )?;
                Some(self.table.get_set(h)?.clone())
            }
            None => None,
        };
        // Admission control: charge nnz (edge count) BEFORE doing the O(E)
        // scatter, so an exhausted budget stops the work rather than accounting
        // for it after the fact (proposal §5.1 — the meter must fail closed).
        self.charge(graph.edge_count() as u64)?;

        if let Some(src) = src_i64 {
            // Exact integer path-counting: out[v] += Σ_{u→v} src[u]. Unweighted
            // (a path count has no edge-weight meaning), accumulated in i64 so a
            // count beyond 2⁵³ stays exact where f64 would round (F-9).
            let mut out = vec![0i64; n];
            for u in 0..n as u32 {
                let contrib = src[u as usize];
                if contrib == 0 {
                    continue;
                }
                let out_n: &[u32] = if matches!(dir, Direction::Out | Direction::Both) {
                    graph.out_neighbors(u)
                } else {
                    &[]
                };
                let in_n: &[u32] = if matches!(dir, Direction::In | Direction::Both) {
                    graph.in_neighbors(u)
                } else {
                    &[]
                };
                for &v in out_n.iter().chain(in_n) {
                    out[v as usize] = out[v as usize].saturating_add(contrib);
                }
            }
            if let Some(m) = &mask_set {
                for (v, slot) in out.iter_mut().enumerate() {
                    #[expect(
                        clippy::cast_possible_truncation,
                        reason = "vertex index bounded by n which fits u32"
                    )]
                    if !m.contains(v as u32) {
                        *slot = 0;
                    }
                }
            }
            self.charge(graph.edge_count() as u64)?;
            return self.alloc_tensor(Tensor::from_i64(out), Origin::Graph(g));
        }

        let src = src_f64.expect("non-i64 tensor captured an f64 source");
        let has_w = graph.has_weights();

        // Identity element of the additive monoid.
        let identity = match sr {
            Semiring::Reachability => 0.0,
            Semiring::ShortestPath | Semiring::Propagate => f64::INFINITY,
            Semiring::LinearAlgebra => 0.0,
            Semiring::MinMax => f64::NEG_INFINITY,
        };
        let mut out = vec![identity; n];

        // Scatter each source's contribution across its edges (dir = which
        // adjacency to walk). Accumulate at the target under the semiring's
        // additive monoid; the multiplicative op combines the source value with
        // the edge weight.
        for u in 0..n as u32 {
            let contrib = src[u as usize];
            if matches!(sr, Semiring::LinearAlgebra) && contrib == 0.0 {
                continue; // sparse fast path
            }
            // `Both` unions out+in; `idx` enumerates the combined walk, but the
            // weight below is only read for `Out` (where in_n is empty, so idx is
            // the true out-edge index). Both/In are unweighted, so idx is unused
            // there.
            let out_n: &[u32] = if matches!(dir, Direction::Out | Direction::Both) {
                graph.out_neighbors(u)
            } else {
                &[]
            };
            let in_n: &[u32] = if matches!(dir, Direction::In | Direction::Both) {
                graph.in_neighbors(u)
            } else {
                &[]
            };
            for (idx, &v) in out_n.iter().chain(in_n).enumerate() {
                // Edge weights are only stored for the OUT adjacency; the reverse
                // CSR carries none. Fetching `out_weight(u, idx)` for an In-edge
                // index reads the wrong (or an out-of-bounds) slot, so weighted
                // In- and Both-direction are treated as unweighted (w = 1).
                // Out-direction is exact.
                let w = if has_w && matches!(dir, Direction::Out) {
                    graph.out_weight(u, idx)
                } else {
                    1.0
                };
                let acc = &mut out[v as usize];
                match sr {
                    Semiring::Reachability => {
                        if contrib != 0.0 {
                            *acc = 1.0;
                        }
                    }
                    Semiring::ShortestPath => *acc = acc.min(contrib + w),
                    Semiring::Propagate => *acc = acc.min(contrib),
                    Semiring::LinearAlgebra => *acc += contrib * w,
                    Semiring::MinMax => *acc = acc.max(contrib.min(w)),
                }
            }
        }

        // Fused mask: positions outside the mask are reset to identity, so
        // `spmv(mask=m)` equals `spmv` then filter-by-m without materializing the
        // intermediate (proposal metamorphic property M-4).
        if let Some(m) = mask_set {
            for (v, slot_out) in out.iter_mut().enumerate() {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "vertex index bounded by n which fits u32"
                )]
                if !m.contains(v as u32) {
                    *slot_out = identity;
                }
            }
        }

        self.charge(graph.edge_count() as u64)?;
        self.alloc_tensor(Tensor::from_f64(out), Origin::Graph(g))
    }

    fn zero_map(&mut self, g: Handle, ty: DType) -> Result<Handle, FnError> {
        let n = self.table.get_graph(g)?.vertex_count();
        self.charge(n as u64)?;
        // An I64 zero map seeds an exact path-counting run (F-9); every other
        // dtype uses the f64 buffer (the v1 compute default).
        let tensor = if matches!(ty, DType::I64) {
            Tensor::from_i64(vec![0; n])
        } else {
            Tensor::from_f64(vec![0.0; n])
        };
        self.alloc_tensor(tensor, Origin::Graph(g))
    }

    fn scatter(&mut self, map: Handle, frontier: Handle, value: Scalar) -> Result<Handle, FnError> {
        let t = self.table.get_tensor(map)?;
        // The frontier is a `VertexSet`, so its members are vertex slots. Writing
        // them into an `[E]` tensor would index edges by vertex slot.
        if t.is_edge_shaped() {
            return Err(error::shape_mismatch(
                "scatter writes vertex slots, so it expects a [V] map, got a [E] tensor",
            ));
        }
        // The frontier's slots index the map, so both must name the same
        // vertices; the result carries the unified space.
        let origin = self.require_compatible_origins(
            t.origin(),
            self.table.get_set(frontier)?.origin(),
            "scatter",
        )?;
        if let Some(ivals) = t.values_i64() {
            let mut out = ivals.to_vec();
            let v = value.as_i64();
            let set = self.table.get_set(frontier)?;
            for slot in set.iter() {
                out[slot as usize] = v;
            }
            self.charge(out.len() as u64)?;
            return self.alloc_tensor(Tensor::from_i64(out), origin);
        }
        let mut out = t.values().to_vec();
        let set = self.table.get_set(frontier)?;
        let v = value.as_f64();
        for slot in set.iter() {
            out[slot as usize] = v;
        }
        self.charge(out.len() as u64)?;
        self.alloc_tensor(Tensor::from_f64(out), origin)
    }

    fn map_apply(&mut self, map: Handle, op: MapOp) -> Result<Handle, FnError> {
        let t = self.table.get_tensor(map)?;
        if t.is_i64() {
            return Err(error::shape_mismatch("map_apply requires an f64 map"));
        }
        // Elementwise: the operation is shape-preserving, so a `[E]` tensor stays
        // `[E]` rather than collapsing to the `[V]` default (proposal §5).
        let shape = t.shape();
        let origin = t.origin();
        let x = t.values();
        let n = x.len();
        let out: Vec<f64> = match op {
            MapOp::Scale(a) => x.iter().map(|v| v * a).collect(),
            MapOp::AxPlusB(a, b) => x.iter().map(|v| a * v + b).collect(),
            // recip(0) = 0 so dangling (zero out-degree) rows drop out (§4.4).
            MapOp::Recip => x
                .iter()
                .map(|&v| if v == 0.0 { 0.0 } else { 1.0 / v })
                .collect(),
            MapOp::Log => x.iter().map(|v| v.ln()).collect(),
            MapOp::Sqrt => x.iter().map(|v| v.sqrt()).collect(),
            MapOp::Exp => x.iter().map(|v| v.exp()).collect(),
            MapOp::Floor => x.iter().map(|v| v.floor()).collect(),
            // Scalar divisor: the `time % 12` shape, without materializing a
            // constant `[V]` map first (`zero_map` + `affine`, two extra ops
            // and two allocations charged on every tick of a stepped loop).
            MapOp::Mod(m) => x.iter().map(|&v| rem_floor(v, m)).collect(),
            MapOp::Normalize(norm) => {
                let denom = match norm {
                    Norm::L1 => x.iter().map(|v| v.abs()).sum::<f64>(),
                    Norm::L2 => x.iter().map(|v| v * v).sum::<f64>().sqrt(),
                };
                if denom == 0.0 {
                    x.to_vec()
                } else {
                    x.iter().map(|v| v / denom).collect()
                }
            }
        };
        self.charge(n as u64)?;
        self.alloc_tensor(Tensor::from_f64_shaped(out, shape), origin)
    }

    fn reduce(
        &mut self,
        map: Handle,
        op: ReduceOp,
        mask: Option<Handle>,
    ) -> Result<Scalar, FnError> {
        // A foreign mask is range-guarded rather than rejected, so every
        // out-of-range slot reads `false` and the reduction quietly returns a
        // partial answer — the worst shape in this family.
        if let Some(m) = mask {
            self.require_compatible_origins(
                self.table.get_tensor(map)?.origin(),
                self.table.get_set(m)?.origin(),
                "reduce",
            )?;
        }
        // Charge |V| before scanning (§5.1): read-only reductions run every
        // convergence iteration, so an unmetered reduce is an amplification hole.
        let n = self.table.get_tensor(map)?.len();
        self.charge(n as u64)?;
        let t = self.table.get_tensor(map)?;
        let mask_set = match mask {
            Some(h) => Some(self.table.get_set(h)?),
            None => None,
        };
        // Fixed ascending-slot order for deterministic float reduction (§5.3).
        let included = |i: usize| mask_set.is_none_or(|m| m.contains(i as u32));
        // Exact integer reductions read the i64 buffer directly, so a summed
        // path count stays exact (F-9). Only Sum/Count have an integer meaning;
        // the norm/min/max forms are f64-only.
        if t.is_i64() {
            let ivals = t.values_i64().expect("i64 tensor exposes an i64 slice");
            return match op {
                ReduceOp::Sum => Ok(Scalar::I64(
                    ivals
                        .iter()
                        .enumerate()
                        .filter(|&(i, _)| included(i))
                        .map(|(_, v)| *v)
                        .sum(),
                )),
                ReduceOp::Count => Ok(Scalar::I64(
                    ivals
                        .iter()
                        .enumerate()
                        .filter(|&(i, _)| included(i))
                        .count() as i64,
                )),
                _ => Err(error::shape_mismatch(
                    "i64 reduce supports only Sum and Count",
                )),
            };
        }
        let vals = t.values();
        // Sums fold from +0.0: `Iterator::sum` over `f64` starts from -0.0, so
        // a reduction over no element returned -0.0 to the guest.
        let result = match op {
            ReduceOp::Sum => vals
                .iter()
                .enumerate()
                .filter(|&(i, _)| included(i))
                .map(|(_, v)| *v)
                .fold(0.0, |acc, x| acc + x),
            ReduceOp::Count => vals
                .iter()
                .enumerate()
                .filter(|&(i, _)| included(i))
                .count() as f64,
            ReduceOp::NormL1 => vals
                .iter()
                .enumerate()
                .filter(|&(i, _)| included(i))
                .map(|(_, v)| v.abs())
                .fold(0.0, |acc, x| acc + x),
            ReduceOp::NormL2 => vals
                .iter()
                .enumerate()
                .filter(|&(i, _)| included(i))
                .map(|(_, v)| v * v)
                .fold(0.0, |acc: f64, x| acc + x)
                .sqrt(),
            ReduceOp::Min => vals
                .iter()
                .enumerate()
                .filter(|&(i, _)| included(i))
                .map(|(_, v)| *v)
                .fold(f64::INFINITY, f64::min),
            ReduceOp::Max => vals
                .iter()
                .enumerate()
                .filter(|&(i, _)| included(i))
                .map(|(_, v)| *v)
                .fold(f64::NEG_INFINITY, f64::max),
        };
        Ok(Scalar::F64(result))
    }

    fn arg_extreme(&mut self, map: Handle, want_max: bool) -> Result<(Vid, Scalar), FnError> {
        let vid_origin = self.table.get_tensor(map)?.origin();
        let n = self.table.get_tensor(map)?.len();
        self.charge(n as u64)?;
        let t = self.table.get_tensor(map)?;
        if let Some(ivals) = t.values_i64() {
            if ivals.is_empty() {
                return Err(error::shape_mismatch(
                    "arg_extreme requires a non-empty map",
                ));
            }
            let mut best_slot = 0usize;
            let mut best = ivals[0];
            for (i, &v) in ivals.iter().enumerate().skip(1) {
                if (want_max && v > best) || (!want_max && v < best) {
                    best = v;
                    best_slot = i;
                }
            }
            #[expect(
                clippy::cast_possible_truncation,
                reason = "slot index bounded by tensor length which fits u32"
            )]
            return Ok((
                self.slot_to_vid_in(best_slot as u32, vid_origin)?,
                Scalar::I64(best),
            ));
        }
        let vals = t.values();
        if vals.is_empty() {
            return Err(error::shape_mismatch(
                "arg_extreme requires a non-empty map",
            ));
        }
        // Lowest-slot-id tie-break (proposal §4.3): a strict `>` / `<` keeps the
        // first (lowest) slot on ties since we scan in ascending order.
        let mut best_slot = 0usize;
        let mut best = vals[0];
        for (i, &v) in vals.iter().enumerate().skip(1) {
            if (want_max && v > best) || (!want_max && v < best) {
                best = v;
                best_slot = i;
            }
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "slot index bounded by tensor length which fits u32"
        )]
        Ok((
            self.slot_to_vid_in(best_slot as u32, vid_origin)?,
            Scalar::F64(best),
        ))
    }

    fn topk(&mut self, map: Handle, k: u32) -> Result<Vec<(Vid, Scalar)>, FnError> {
        let vid_origin = self.table.get_tensor(map)?.origin();
        let n = self.table.get_tensor(map)?.len();
        self.charge(n as u64)?;
        let vid_graph = self.projection_of(vid_origin)?;
        let t = self.table.get_tensor(map)?;
        if let Some(ivals) = t.values_i64() {
            // Sort by value desc, lowest-slot-id tie-break, then take k.
            let mut indexed: Vec<(usize, i64)> = ivals.iter().copied().enumerate().collect();
            indexed.sort_by(|&(ia, a), &(ib, b)| b.cmp(&a).then(ia.cmp(&ib)));
            return Ok(indexed
                .into_iter()
                .take(k as usize)
                .map(|(slot, v)| {
                    #[expect(
                        clippy::cast_possible_truncation,
                        reason = "slot index bounded by tensor length which fits u32"
                    )]
                    (vid_graph.to_vid(slot as u32), Scalar::I64(v))
                })
                .collect());
        }
        // Sort by value desc, lowest-slot-id tie-break, then take k.
        let mut indexed: Vec<(usize, f64)> = t.values().iter().copied().enumerate().collect();
        indexed.sort_by(|&(ia, a), &(ib, b)| {
            b.partial_cmp(&a)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then(ia.cmp(&ib))
        });
        Ok(indexed
            .into_iter()
            .take(k as usize)
            .map(|(slot, v)| {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "slot index bounded by tensor length which fits u32"
                )]
                (vid_graph.to_vid(slot as u32), Scalar::F64(v))
            })
            .collect())
    }

    fn l1_diff(&mut self, a: Handle, b: Handle) -> Result<f64, FnError> {
        let n = {
            let ta = self.table.get_tensor(a)?;
            let tb = self.table.get_tensor(b)?;
            if ta.len() != tb.len() {
                return Err(error::shape_mismatch(
                    "l1_diff requires two maps of equal length",
                ));
            }
            if ta.is_i64() || tb.is_i64() {
                return Err(error::shape_mismatch("l1_diff requires f64 maps"));
            }
            ta.len()
        };
        self.charge(n as u64)?;
        let ta = self.table.get_tensor(a)?;
        let tb = self.table.get_tensor(b)?;
        Ok(ta
            .values()
            .iter()
            .zip(tb.values())
            .map(|(x, y)| (x - y).abs())
            .fold(0.0, |acc, x| acc + x))
    }

    fn emit(&mut self, cols: &[(&str, Handle)]) -> Result<(), FnError> {
        self.refuse_emit_in_record("emit")?;
        // Per-*call* validation only: no repeat within this call, no repeat of a
        // column an earlier call already emitted, no undeclared name. Whether
        // every declared column arrived is a property of the whole session and
        // is checked in `finish_emitted` — every guest shim emits one column per
        // call, so requiring the full set here made a multi-column declaration
        // unsatisfiable (proposal §4.6, error 0x869).
        {
            let mut seen: Vec<&str> = Vec::with_capacity(cols.len());
            for &(name, _) in cols {
                if seen.contains(&name) {
                    return Err(error::emit_schema_mismatch(format!(
                        "emit column `{name}` declared more than once"
                    )));
                }
                // Re-emitting a column is rejected rather than overwritten: the
                // loader's batch assembly resolves each declared field by the
                // *first* matching entry, so a silent append would quietly
                // discard the second value.
                if self.emitted.iter().any(|(prev, _)| prev == name) {
                    return Err(error::emit_schema_mismatch(format!(
                        "emit column `{name}` was already emitted by an earlier call"
                    )));
                }
                if let Some(expected) = &self.expected_columns
                    && !expected.iter().any(|e| e == name)
                {
                    return Err(error::emit_schema_mismatch(format!(
                        "emit column `{name}` is not a declared output field"
                    )));
                }
                seen.push(name);
            }
        }

        // Validate every column is a [V] map of equal length before capturing.
        // Seed the expected length from what earlier calls already captured, so
        // columns stay rectangular across calls and not merely within one.
        let mut captured = Vec::with_capacity(cols.len());
        let mut expected_len: Option<usize> = self.emitted.first().map(|(_, vals)| vals.len());
        for &(name, h) in cols {
            let t = self.table.get_tensor(h)?;
            match expected_len {
                Some(len) if len != t.len() => {
                    return Err(error::emit_schema_mismatch(format!(
                        "emit column `{name}` length {} != {len}",
                        t.len()
                    )));
                }
                _ => expected_len = Some(t.len()),
            }
            // Widen an i64 (path-count) column to the f64 result sink.
            captured.push((name.to_owned(), t.as_f64_vec()));
        }
        // The generic loader batch keys `nodeId` to the projected *input* graph's
        // vertex count (`output::vertex_batch`), so an emit column whose
        // length differs from that count fails downstream as an opaque Arrow "all
        // columns in a record batch must have the same length". Name the mismatch
        // here, at the guest's `emit` call, instead of letting it surface far away
        // (G10). Arena/set-keyed columns that intentionally differ from the input
        // node space are exactly the case this catches — the guest must size its
        // input projection to the emitted space.
        // Identity first: `vertex_batch` keys `nodeId` to the primary projection's
        // IdMap, so a column from a *different* graph of the same vertex count
        // used to pass the length check below and then be labelled with the
        // primary graph's Vids — right shape, wrong rows.
        if let Some(primary) = self.primary_graph_handle {
            for &(name, h) in cols {
                let origin = self.table.get_tensor(h)?.origin();
                if !self
                    .canonical_origin(origin)
                    .compatible_with(self.canonical_origin(Origin::Graph(primary)))
                {
                    // Name the way out, not just the fault. A value computed over
                    // an arena — the shape an arena-native algorithm reports its
                    // results in — is rebased with `rekey`, and a reader who is
                    // told only "different projection" has no way to guess that.
                    let fix = match origin {
                        Origin::Arena(_) => {
                            " — rebase it first with rekey(col, g), which checks the \
                             arena's slot count against the projection's vertices"
                        }
                        _ => "",
                    };
                    return Err(error::emit_schema_mismatch(format!(
                        "emit column `{name}` comes from a different projection \
                         ({origin:?}) than the one the output rows are keyed to{fix}"
                    )));
                }
            }
        }
        if let (Some(len), Some(graph)) = (expected_len, self.primary_graph.as_ref()) {
            let n = graph.vertex_count();
            if len != n {
                return Err(error::emit_schema_mismatch(format!(
                    "emit column length {len} != projected input node count {n}"
                )));
            }
        }
        // Charged per call, so N one-column calls cost exactly what one
        // N-column call did. `charge` also carries the deadline check, which is
        // why it stays here rather than moving to `finish_emitted`.
        self.charge(expected_len.unwrap_or(0) as u64 * cols.len() as u64)?;
        self.emitted.extend(captured);
        Ok(())
    }

    fn random_walks(
        &mut self,
        g: Handle,
        walk_length: usize,
        walks_per_node: usize,
        seeds: &[Vid],
        p: f64,
        q: f64,
        seed: u64,
    ) -> Result<Handle, FnError> {
        let graph = Arc::clone(self.table.get_graph(g)?);
        // Validate every seed maps into the projection before doing any work.
        for &vid in seeds {
            if graph.to_slot(vid).is_none() {
                return Err(error::seed_not_in_projection(vid.as_u64()));
            }
        }
        // The native walker touches Σ walks · length edges; charge that up front.
        let start_count = if seeds.is_empty() {
            graph.vertex_count()
        } else {
            seeds.len()
        };
        self.charge(
            start_count
                .saturating_mul(walks_per_node)
                .saturating_mul(walk_length.max(1)) as u64,
        )?;

        let config = RandomWalkConfig {
            walk_length,
            walks_per_node,
            start_nodes: seeds.to_vec(),
            return_param: p,
            in_out_param: q,
            seed: Some(seed),
        };
        let result = uni_algo::algo::interrupt::run(|| RandomWalk::run(&graph, config))
            .map_err(|e| error::arg_validation(format!("random_walks: {e}")).with_cause(e))?
            .map_err(|e| error::arg_validation(format!("random_walks: {e}")))?;
        // Store walks as slot sequences (translate each Vid back to its slot).
        let mut walks: Vec<Vec<u32>> = Vec::with_capacity(result.walks.len());
        for walk in &result.walks {
            let mut slots = Vec::with_capacity(walk.len());
            for &vid in walk {
                let slot = graph
                    .to_slot(vid)
                    .ok_or_else(|| error::seed_not_in_projection(vid.as_u64()))?;
                slots.push(slot);
            }
            walks.push(slots);
        }
        self.alloc_walks(WalkMatrix::new(walks), Origin::Graph(g))
    }

    fn sample(&mut self, prob: Handle, seed: u64, iter: u64) -> Result<Handle, FnError> {
        let origin = self.table.get_tensor(prob)?.origin();
        // Read the [V] probabilities. `sample` runs on the f64 probability path;
        // an i64-backed tensor is a dtype mismatch (0x862), never a panic.
        let probs = {
            let t = self.table.get_tensor(prob)?;
            if t.is_i64() {
                return Err(error::shape_mismatch(
                    "sample expects an f64 [V] probability tensor, got i64",
                ));
            }
            t.values().to_vec()
        };
        // A NaN probability satisfies neither endpoint guard in
        // `sample_bernoulli` and then loses `unit < prob`, so those draws would
        // silently never fire. Reject before charging any budget. The check
        // lives here rather than in `sample_bernoulli`, which is the
        // differential suite's independent oracle and must stay a plain `bool`.
        if probs.iter().any(|p| p.is_nan()) {
            return Err(error::arg_validation(
                "sampling probabilities must not contain NaN: a NaN draw never fires, \
                 which would silently drop those elements from the mask",
            ));
        }
        let mut mask = VertexSet::with_capacity(probs.len());
        // Charge |V| — one draw per element — checked every BUDGET_CHECK_CHUNK
        // draws so a huge tensor against a small budget fails closed with at most
        // one chunk of overshoot (proposal §5.1 / test S-5).
        let mut since_check: u64 = 0;
        for (slot, &p) in probs.iter().enumerate() {
            if sample_bernoulli(p, seed, iter, slot as u64) {
                // `slot` is bounded by the tensor length (the projection vertex
                // count), which fits u32 by the same invariant `VertexSet` holds.
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "slot index is bounded by the projection vertex count"
                )]
                mask.insert(slot as u32);
            }
            since_check += 1;
            if since_check >= BUDGET_CHECK_CHUNK {
                self.charge(since_check)?;
                since_check = 0;
            }
        }
        if since_check > 0 {
            self.charge(since_check)?;
        }
        self.alloc_set(mask, origin)
    }

    fn edge_weights(&mut self, g: Handle) -> Result<Handle, FnError> {
        let graph = Arc::clone(self.table.get_graph(g)?);
        let e = graph.edge_count();
        let has_w = graph.has_weights();
        let mut vals = Vec::with_capacity(e);
        for u in 0..graph.vertex_count() as u32 {
            let deg = graph.out_degree(u) as usize;
            for k in 0..deg {
                vals.push(if has_w { graph.out_weight(u, k) } else { 1.0 });
            }
        }
        self.charge(e as u64)?;
        self.alloc_tensor(Tensor::from_f64_edge(vals), Origin::Graph(g))
    }

    fn edge_property(&mut self, g: Handle, name: &str) -> Result<Handle, FnError> {
        let graph = Arc::clone(self.table.get_graph(g)?);
        let vals = graph
            .edge_property(name)
            .ok_or_else(|| {
                error::arg_validation(format!(
                    "edge_property: `{name}` was not projected (add it to edgeProperties)"
                ))
            })?
            .to_vec();
        self.charge(vals.len() as u64)?;
        self.alloc_tensor(Tensor::from_f64_edge(vals), Origin::Graph(g))
    }

    fn node_property(&mut self, g: Handle, name: &str) -> Result<Handle, FnError> {
        let graph = Arc::clone(self.table.get_graph(g)?);
        let vals = graph
            .node_property(name)
            .ok_or_else(|| {
                error::arg_validation(format!(
                    "node_property: `{name}` was not projected (add it to nodeProperties)"
                ))
            })?
            .to_vec();
        self.charge(vals.len() as u64)?;
        self.alloc_tensor(Tensor::from_f64(vals), Origin::Graph(g))
    }

    fn edges_all(&mut self, g: Handle) -> Result<Handle, FnError> {
        let e = self.table.get_graph(g)?.edge_count();
        let mut mask = EdgeSet::with_capacity(e);
        for edge in 0..e as u32 {
            mask.insert(edge);
        }
        self.charge(e as u64)?;
        self.alloc_edge_set(mask, Origin::Graph(g))
    }

    fn segmented_reduce(&mut self, values: Handle, groups: Handle) -> Result<Handle, FnError> {
        let vals = {
            let t = self.table.get_tensor(values)?;
            if t.is_i64() {
                return Err(error::shape_mismatch(
                    "segmented_reduce operates on the f64 path",
                ));
            }
            t.values().to_vec()
        };
        let shape = self.table.get_tensor(values)?.shape();
        let origin = self.table.get_tensor(values)?.origin();
        let grp = {
            let t = self.table.get_tensor(groups)?;
            if t.is_i64() {
                return Err(error::shape_mismatch(
                    "segmented_reduce group labels must be an f64 map",
                ));
            }
            if t.shape() != shape {
                return Err(error::shape_mismatch(format!(
                    "segmented_reduce values and groups must share a shape, got {shape:?} and {:?}",
                    t.shape()
                )));
            }
            if !t.origin().compatible_with(origin) {
                return Err(error::shape_mismatch(
                    "segmented_reduce values and groups come from different index spaces",
                ));
            }
            t.values().to_vec()
        };
        if vals.len() != grp.len() {
            return Err(error::shape_mismatch(
                "segmented_reduce values and groups must be the same [V] length",
            ));
        }
        // Bucket values by group label (exact f64 bits), preserving membership.
        let mut buckets: std::collections::HashMap<u64, Vec<f64>> =
            std::collections::HashMap::new();
        for (&g, &v) in grp.iter().zip(vals.iter()) {
            buckets.entry(g.to_bits()).or_default().push(v);
        }
        // Determinism-owning per-group total: order/partition-independent bits.
        let totals: std::collections::HashMap<u64, f64> = buckets
            .into_iter()
            .map(|(k, group_vals)| (k, uni_algo::algo::reduce::deterministic_sum(&group_vals)))
            .collect();
        let out: Vec<f64> = grp.iter().map(|&g| totals[&g.to_bits()]).collect();
        self.charge(vals.len() as u64)?;
        // The result is keyed to the same space as its operands, one total per
        // element — so it keeps their shape rather than collapsing to `[V]`.
        self.alloc_tensor(Tensor::from_f64_shaped(out, shape), origin)
    }

    fn sample_edges(&mut self, prob: Handle, seed: u64, iter: u64) -> Result<Handle, FnError> {
        let origin = self.table.get_tensor(prob)?.origin();
        // Read the [E] probabilities; reject a [V] map or an i64 buffer (0x862).
        let probs = {
            let t = self.table.get_tensor(prob)?;
            if !t.is_edge_shaped() {
                return Err(error::shape_mismatch(
                    "sample_edges expects a [E] probability tensor, got a [V] map",
                ));
            }
            if t.is_i64() {
                return Err(error::shape_mismatch(
                    "sample_edges expects an f64 [E] probability tensor, got i64",
                ));
            }
            t.values().to_vec()
        };
        // A NaN probability satisfies neither endpoint guard in
        // `sample_bernoulli` and then loses `unit < prob`, so those draws would
        // silently never fire. Reject before charging any budget. The check
        // lives here rather than in `sample_bernoulli`, which is the
        // differential suite's independent oracle and must stay a plain `bool`.
        if probs.iter().any(|p| p.is_nan()) {
            return Err(error::arg_validation(
                "sampling probabilities must not contain NaN: a NaN draw never fires, \
                 which would silently drop those elements from the mask",
            ));
        }
        let mut mask = EdgeSet::with_capacity(probs.len());
        let mut since_check: u64 = 0;
        for (edge, &p) in probs.iter().enumerate() {
            if sample_bernoulli(p, seed, iter, edge as u64) {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "edge index is bounded by the projection edge count"
                )]
                mask.insert(edge as u32);
            }
            since_check += 1;
            if since_check >= BUDGET_CHECK_CHUNK {
                self.charge(since_check)?;
                since_check = 0;
            }
        }
        if since_check > 0 {
            self.charge(since_check)?;
        }
        self.alloc_edge_set(mask, origin)
    }

    fn sample_edges_undirected(
        &mut self,
        g: Handle,
        prob: Handle,
        seed: u64,
        iter: u64,
    ) -> Result<Handle, FnError> {
        self.require_compatible_origins(
            self.table.get_tensor(prob)?.origin(),
            Origin::Graph(g),
            "sample_edges_undirected",
        )?;
        let graph = Arc::clone(self.table.get_graph(g)?);
        // Same [E] probability validation as sample_edges.
        let probs = {
            let t = self.table.get_tensor(prob)?;
            if !t.is_edge_shaped() {
                return Err(error::shape_mismatch(
                    "sample_edges_undirected expects a [E] probability tensor, got a [V] map",
                ));
            }
            if t.is_i64() {
                return Err(error::shape_mismatch(
                    "sample_edges_undirected expects an f64 [E] probability tensor, got i64",
                ));
            }
            t.values().to_vec()
        };
        // A NaN probability satisfies neither endpoint guard in
        // `sample_bernoulli` and then loses `unit < prob`, so those draws would
        // silently never fire. Reject before charging any budget. The check
        // lives here rather than in `sample_bernoulli`, which is the
        // differential suite's independent oracle and must stay a plain `bool`.
        if probs.iter().any(|p| p.is_nan()) {
            return Err(error::arg_validation(
                "sampling probabilities must not contain NaN: a NaN draw never fires, \
                 which would silently drop those elements from the mask",
            ));
        }
        let mut mask = EdgeSet::with_capacity(probs.len());
        let mut since_check: u64 = 0;
        for u in 0..graph.vertex_count() as u32 {
            let base = graph.out_edge_start(u);
            for (k, &v) in graph.out_neighbors(u).iter().enumerate() {
                let edge = base + k;
                // Canonical undirected key: both half-edges (u->v and v->u) hash
                // the same unordered endpoint pair, so they share one Bernoulli
                // draw — "the undirected link is up or down as a unit" (G5). With
                // symmetric per-edge probabilities the two halves fire together;
                // the key collides on parallel edges (multigraph), which the
                // retained-Eid follow-up would resolve.
                let (lo, hi) = if u <= v { (u, v) } else { (v, u) };
                let key = (u64::from(lo) << 32) | u64::from(hi);
                let p = probs.get(edge).copied().unwrap_or(0.0);
                if sample_bernoulli(p, seed, iter, key) {
                    #[expect(
                        clippy::cast_possible_truncation,
                        reason = "edge index is bounded by the projection edge count"
                    )]
                    mask.insert(edge as u32);
                }
                since_check += 1;
                if since_check >= BUDGET_CHECK_CHUNK {
                    self.charge(since_check)?;
                    since_check = 0;
                }
            }
        }
        if since_check > 0 {
            self.charge(since_check)?;
        }
        self.alloc_edge_set(mask, Origin::Graph(g))
    }

    fn edge_set_len(&self, m: Handle) -> Result<u64, FnError> {
        Ok(self.table.get_edge_set(m)?.len() as u64)
    }

    fn edge_mask_window(&mut self, edge_vals: Handle, lo: f64, hi: f64) -> Result<Handle, FnError> {
        let origin = self.table.get_tensor(edge_vals)?.origin();
        let vals = {
            let t = self.table.get_tensor(edge_vals)?;
            if !t.is_edge_shaped() {
                return Err(error::shape_mismatch(
                    "edge_mask_window expects a [E] tensor, got a [V] map",
                ));
            }
            if t.is_i64() {
                return Err(error::shape_mismatch(
                    "edge_mask_window expects an f64 [E] tensor, got i64",
                ));
            }
            t.values().to_vec()
        };
        let mut mask = EdgeSet::with_capacity(vals.len());
        for (edge, &v) in vals.iter().enumerate() {
            if v >= lo && v <= hi {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "edge index bounded by the projection edge count"
                )]
                mask.insert(edge as u32);
            }
        }
        self.charge(vals.len() as u64)?;
        self.alloc_edge_set(mask, origin)
    }

    fn edge_intersect(&mut self, a: Handle, b: Handle) -> Result<Handle, FnError> {
        // The vertex-set trio got this guard when multi-graph sessions made
        // `zip_with`'s assert reachable; the edge-set pair was missed.
        Self::require_same_capacity(
            self.table.get_edge_set(a)?.capacity(),
            self.table.get_edge_set(b)?.capacity(),
            "edge_intersect",
        )?;
        let origin = self.require_compatible_origins(
            self.table.get_edge_set(a)?.origin(),
            self.table.get_edge_set(b)?.origin(),
            "edge_intersect",
        )?;
        let sa = self.table.get_edge_set(a)?.clone();
        let sb = self.table.get_edge_set(b)?;
        let out = sa.intersect(sb);
        self.charge(out.capacity() as u64)?;
        self.alloc_edge_set(out, origin)
    }

    fn edge_union(&mut self, a: Handle, b: Handle) -> Result<Handle, FnError> {
        // The vertex-set trio got this guard when multi-graph sessions made
        // `zip_with`'s assert reachable; the edge-set pair was missed.
        Self::require_same_capacity(
            self.table.get_edge_set(a)?.capacity(),
            self.table.get_edge_set(b)?.capacity(),
            "edge_union",
        )?;
        let origin = self.require_compatible_origins(
            self.table.get_edge_set(a)?.origin(),
            self.table.get_edge_set(b)?.origin(),
            "edge_union",
        )?;
        let sa = self.table.get_edge_set(a)?.clone();
        let sb = self.table.get_edge_set(b)?;
        let out = sa.union(sb);
        self.charge(out.capacity() as u64)?;
        self.alloc_edge_set(out, origin)
    }

    fn expand_masked(
        &mut self,
        g: Handle,
        frontier: Handle,
        dir: Direction,
        exclude: Option<Handle>,
        edge_mask: Handle,
    ) -> Result<Handle, FnError> {
        self.require_compatible_origins(
            self.table.get_set(frontier)?.origin(),
            Origin::Graph(g),
            "expand_masked",
        )?;
        if !matches!(dir, Direction::Out) {
            return Err(error::arg_validation(
                "expand_masked is defined on the out-CSR; use Direction::Out",
            ));
        }
        self.require_compatible_origins(
            self.table.get_edge_set(edge_mask)?.origin(),
            Origin::Graph(g),
            "expand_masked edge mask",
        )?;
        let graph = Arc::clone(self.table.get_graph(g)?);
        let front = self.table.get_set(frontier)?.clone();
        let mask = self.table.get_edge_set(edge_mask)?.clone();
        let excl = self.exclude_set_for(exclude, g, "expand_masked")?;
        let mut out = VertexSet::with_capacity(graph.vertex_count());
        let mut since_check: u64 = 0;
        for u in front.iter() {
            let base = graph.out_edge_start(u);
            for (k, &v) in graph.out_neighbors(u).iter().enumerate() {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "edge index bounded by the projection edge count which fits u32"
                )]
                let active = mask.contains((base + k) as u32);
                if active && excl.as_ref().is_none_or(|e| !e.contains(v)) {
                    out.insert(v);
                }
                since_check += 1;
                if since_check >= BUDGET_CHECK_CHUNK {
                    self.charge(since_check)?;
                    since_check = 0;
                }
            }
        }
        self.charge(since_check)?;
        self.alloc_set(out, Origin::Graph(g))
    }

    fn expand_sampled(
        &mut self,
        g: Handle,
        frontier: Handle,
        dir: Direction,
        exclude: Option<Handle>,
        prob: Handle,
        seed: u64,
        iter: u64,
    ) -> Result<Handle, FnError> {
        self.require_compatible_origins(
            self.table.get_set(frontier)?.origin(),
            Origin::Graph(g),
            "expand_sampled",
        )?;
        self.require_compatible_origins(
            self.table.get_tensor(prob)?.origin(),
            Origin::Graph(g),
            "expand_sampled probabilities",
        )?;
        if !matches!(dir, Direction::Out) {
            return Err(error::arg_validation(
                "expand_sampled is defined on the out-CSR; use Direction::Out",
            ));
        }
        let graph = Arc::clone(self.table.get_graph(g)?);
        let front = self.table.get_set(frontier)?.clone();
        let probs = {
            let t = self.table.get_tensor(prob)?;
            if !t.is_edge_shaped() {
                return Err(error::shape_mismatch(
                    "expand_sampled expects a [E] probability tensor, got a [V] map",
                ));
            }
            if t.is_i64() {
                return Err(error::shape_mismatch(
                    "expand_sampled expects an f64 [E] probability tensor, got i64",
                ));
            }
            t.values().to_vec()
        };
        // A NaN probability satisfies neither endpoint guard in
        // `sample_bernoulli` and then loses `unit < prob`, so those draws would
        // silently never fire. Reject before charging any budget. The check
        // lives here rather than in `sample_bernoulli`, which is the
        // differential suite's independent oracle and must stay a plain `bool`.
        if probs.iter().any(|p| p.is_nan()) {
            return Err(error::arg_validation(
                "sampling probabilities must not contain NaN: a NaN draw never fires, \
                 which would silently drop those elements from the mask",
            ));
        }
        // The draw is keyed by global CSR out-edge index, so a probability tensor
        // shorter than the edge count would index past its end. `sample_edges`
        // derives its mask capacity from the tensor and is safe; here the graph
        // supplies the indices, so the tensor must cover them.
        if probs.len() != graph.edge_count() {
            return Err(error::shape_mismatch(format!(
                "expand_sampled: probability tensor has {} entries but the \
                 projection has {} edges",
                probs.len(),
                graph.edge_count()
            )));
        }
        let excl = self.exclude_set_for(exclude, g, "expand_sampled")?;
        let mut out = VertexSet::with_capacity(graph.vertex_count());
        let mut since_check: u64 = 0;
        for u in front.iter() {
            let base = graph.out_edge_start(u);
            for (k, &v) in graph.out_neighbors(u).iter().enumerate() {
                let edge = base + k;
                // Same per-edge Bernoulli keying as `sample_edges`, so a fused
                // percolation equals `sample_edges` + `expand_masked` — but only
                // the current frontier's out-edges are drawn (G7).
                let p = probs.get(edge).copied().unwrap_or(0.0);
                if sample_bernoulli(p, seed, iter, edge as u64)
                    && excl.as_ref().is_none_or(|e| !e.contains(v))
                {
                    out.insert(v);
                }
                since_check += 1;
                if since_check >= BUDGET_CHECK_CHUNK {
                    self.charge(since_check)?;
                    since_check = 0;
                }
            }
        }
        self.charge(since_check)?;
        self.alloc_set(out, Origin::Graph(g))
    }

    fn spmv_masked(
        &mut self,
        g: Handle,
        vec: Handle,
        sr: Semiring,
        edge_mask: Handle,
    ) -> Result<Handle, FnError> {
        self.require_compatible_origins(
            self.table.get_tensor(vec)?.origin(),
            Origin::Graph(g),
            "spmv_masked",
        )?;
        self.require_compatible_origins(
            self.table.get_edge_set(edge_mask)?.origin(),
            Origin::Graph(g),
            "spmv_masked edge mask",
        )?;
        let graph = Arc::clone(self.table.get_graph(g)?);
        let n = graph.vertex_count();
        let input = self.table.get_tensor(vec)?;
        if input.is_i64() {
            return Err(error::shape_mismatch(
                "spmv_masked supports only the f64 path",
            ));
        }
        if input.len() != n {
            return Err(error::shape_mismatch(
                "spmv_masked input must be a [V] map matching the graph",
            ));
        }
        let src = input.values().to_vec();
        let mask = self.table.get_edge_set(edge_mask)?.clone();
        let has_w = graph.has_weights();
        self.charge(graph.edge_count() as u64)?;

        let identity = match sr {
            Semiring::Reachability | Semiring::LinearAlgebra => 0.0,
            Semiring::ShortestPath | Semiring::Propagate => f64::INFINITY,
            Semiring::MinMax => f64::NEG_INFINITY,
        };
        let mut out = vec![identity; n];
        for u in 0..n as u32 {
            let contrib = src[u as usize];
            if matches!(sr, Semiring::LinearAlgebra) && contrib == 0.0 {
                continue;
            }
            let base = graph.out_edge_start(u);
            for (k, &v) in graph.out_neighbors(u).iter().enumerate() {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "edge index bounded by the projection edge count which fits u32"
                )]
                if !mask.contains((base + k) as u32) {
                    continue;
                }
                let w = if has_w { graph.out_weight(u, k) } else { 1.0 };
                let acc = &mut out[v as usize];
                match sr {
                    Semiring::Reachability => *acc = if contrib != 0.0 { 1.0 } else { *acc },
                    Semiring::LinearAlgebra => *acc += contrib * w,
                    Semiring::ShortestPath => *acc = acc.min(contrib + w),
                    Semiring::Propagate => *acc = acc.min(contrib),
                    Semiring::MinMax => *acc = acc.max(contrib.min(w)),
                }
            }
        }
        self.alloc_tensor(Tensor::from_f64(out), Origin::Graph(g))
    }

    fn rekey(&mut self, value: Handle, g: Handle) -> Result<Handle, FnError> {
        let target = Arc::clone(self.table.get_graph(g)?);
        // Resolve the source projection from the value's own origin. An
        // arena-keyed value has no vertices to correspond, and an untracked one
        // is already permissive -- neither needs (or can have) a verified re-key.
        let origin = self.origin_of(value)?;
        // An arena-keyed value can be rebased too, but the check is weaker and
        // the difference is worth stating. Two graph projections both carry
        // slot->Vid maps, so their correspondence is *verifiable*. Arena slots
        // carry no vertex identity at all, so "my slot i is your vertex i" is a
        // claim only the guest can make; the host can check the counts agree and
        // nothing more. This is still stricter than accepting it silently, which
        // is what `emit` did before it checked provenance -- the guest now has to
        // say what it means, at one call site, in the open.
        let src_h = match origin {
            Origin::Graph(h) => h,
            Origin::Arena(_) => {
                // Compare the *value's* length, not the arena's total live slots.
                // A guest that gathers a subset — the arms of a bandit, the
                // frontier of a search — produces a column shorter than the arena
                // and pairs it with a projection sized to that subset. Checking
                // the arena's total refused exactly that, forcing the caller to
                // reshape the projection around an implementation detail of the
                // arena. The length is also the only thing that has to line up:
                // slot i of the *value* is row i of the output either way.
                let len = self.table.get_tensor(value)?.len();
                let n = target.vertex_count();
                if len != n {
                    return Err(error::shape_mismatch(format!(
                        "rekey: the value has {len} elements but the projection has \
                         {n} vertices, so element i cannot be vertex i"
                    )));
                }
                self.charge(n as u64)?;
                let copy = self.table.get_tensor(value)?.clone();
                return self.alloc_tensor(copy, Origin::Graph(g));
            }
            Origin::Untracked => {
                return Err(error::shape_mismatch(
                    "rekey moves a value between index spaces, but this value has \
                     no known space -- it already combines with anything",
                ));
            }
        };
        if src_h == g {
            return Err(error::arg_validation(
                "rekey: the value is already keyed to this projection",
            ));
        }
        // Reject an unusable value *before* charging the correspondence walk: a
        // call that could never succeed must not debit the meter.
        match value.kind() {
            Some(HandleKind::VertexSet) => {}
            Some(HandleKind::Tensor) => {
                if self.table.get_tensor(value)?.is_edge_shaped() {
                    return Err(error::shape_mismatch(
                        "rekey accepts [V] values only: CSR edge order belongs to one \
                         projection's topology and does not carry across",
                    ));
                }
            }
            other => {
                return Err(error::shape_mismatch(format!(
                    "rekey accepts [V] tensors and vertex sets, got {other:?}"
                )));
            }
        }
        let source = Arc::clone(self.table.get_graph(src_h)?);
        if source.vertex_count() != target.vertex_count() {
            return Err(error::shape_mismatch(format!(
                "rekey: the projections have {} and {} vertices, so they cannot \
                 describe the same vertex set",
                source.vertex_count(),
                target.vertex_count()
            )));
        }
        self.charge(source.vertex_count() as u64)?;
        for slot in 0..source.vertex_count() as u32 {
            let (a, b) = (source.to_vid(slot), target.to_vid(slot));
            if a != b {
                return Err(error::shape_mismatch(format!(
                    "rekey: slot {slot} is vertex {} in the source projection but {} \
                     in the target, so the two do not describe the same vertices",
                    a.as_u64(),
                    b.as_u64()
                )));
            }
        }
        // Verified: reproduce the value under the target's identity. The kind was
        // narrowed to these two above, so anything else is unreachable.
        match value.kind() {
            Some(HandleKind::Tensor) => {
                let copy = self.table.get_tensor(value)?.clone();
                self.alloc_tensor(copy, Origin::Graph(g))
            }
            _ => {
                let copy = self.table.get_set(value)?.clone();
                self.alloc_set(copy, Origin::Graph(g))
            }
        }
    }

    fn walk_visit_counts(&mut self, walks: Handle, g: Handle) -> Result<Handle, FnError> {
        self.require_compatible_origins(
            self.table.get_walks(walks)?.origin(),
            Origin::Graph(g),
            "walk_visit_counts",
        )?;
        let n = self.table.get_graph(g)?.vertex_count();
        let wm = self.table.get_walks(walks)?;
        let total_steps: usize = wm.walks().iter().map(Vec::len).sum();
        // The counter is sized from `g`, but the slots come from `walks`. A
        // `Walks` handle produced over a larger graph indexed out of bounds and
        // panicked the host; name the mismatch instead. The origin check above
        // catches the equal-`|V|` case this range check structurally cannot.
        if let Some(bad) = wm
            .walks()
            .iter()
            .flat_map(|w| w.iter())
            .find(|&&slot| slot as usize >= n)
        {
            return Err(error::shape_mismatch(format!(
                "walk_visit_counts: walk slot {bad} is outside the projection's \
                 {n} vertices — the walks were produced over a different graph"
            )));
        }
        let mut counts = vec![0.0f64; n];
        for walk in wm.walks() {
            for &slot in walk {
                counts[slot as usize] += 1.0;
            }
        }
        self.charge(total_steps as u64)?;
        self.alloc_tensor(Tensor::from_f64(counts), Origin::Graph(g))
    }

    fn emit_walks(&mut self, walks: Handle) -> Result<(), FnError> {
        self.refuse_emit_in_record("emit_walks")?;
        // Copy the slot rows out first, releasing the `&WalkMatrix` borrow of
        // `self.table` before the `&self` slot→Vid translation below.
        let origin = self.table.get_walks(walks)?.origin();
        let rows: Vec<Vec<u32>> = self.table.get_walks(walks)?.walks().to_vec();
        let total_steps: usize = rows.iter().map(Vec::len).sum();
        self.charge(total_steps as u64)?;
        let mut out = Vec::with_capacity(total_steps);
        for (walk_id, walk) in rows.iter().enumerate() {
            for (step, &slot) in walk.iter().enumerate() {
                let vid = self.slot_to_vid_in(slot, origin)?;
                #[expect(
                    clippy::cast_possible_wrap,
                    reason = "walk_id/step and Cypher vids fit i64 in practice"
                )]
                out.push((walk_id as i64, step as i64, vid.as_u64() as i64));
            }
        }
        self.emitted_walks = out;
        Ok(())
    }

    fn neighborhood_overlap(
        &mut self,
        g: Handle,
        source: Vid,
        metric: OverlapMetric,
    ) -> Result<Handle, FnError> {
        let graph = Arc::clone(self.table.get_graph(g)?);
        let n = graph.vertex_count();
        let src = graph
            .to_slot(source)
            .ok_or_else(|| error::seed_not_in_projection(source.as_u64()))?;
        // Undirected neighbourhood of a slot: sorted, deduped out ∪ in neighbours.
        let undirected = |u: u32| -> Vec<u32> {
            let mut ns: Vec<u32> = graph.out_neighbors(u).to_vec();
            if graph.has_reverse() {
                ns.extend_from_slice(graph.in_neighbors(u));
            }
            ns.sort_unstable();
            ns.dedup();
            ns
        };
        let src_nbrs = undirected(src);
        // O(Σ_v (deg(src) + deg(v))) — charge each vertex's neighbourhood scan.
        let mut charged = 0u64;
        // Adamic-Adar weights each shared neighbour `w` by `1 / ln(deg(w))`, so
        // precompute the per-slot weight (0 where deg ≤ 1, since ln(1) = 0). This
        // is one extra O(Σ deg) undirected scan; charge its real cost.
        let aa_weight: Option<Vec<f64>> = if matches!(metric, OverlapMetric::AdamicAdar) {
            let mut weights = Vec::with_capacity(n);
            for w in 0..n as u32 {
                let d = undirected(w).len();
                charged += d as u64;
                let d = d as f64;
                weights.push(if d > 1.0 { 1.0 / d.ln() } else { 0.0 });
            }
            Some(weights)
        } else {
            None
        };
        let mut out = vec![0.0f64; n];
        for v in 0..n as u32 {
            if v == src {
                continue;
            }
            let v_nbrs = undirected(v);
            charged += (src_nbrs.len() + v_nbrs.len()) as u64;
            out[v as usize] = overlap_value(&src_nbrs, &v_nbrs, metric, aa_weight.as_deref());
        }
        self.charge(charged.max(n as u64))?;
        self.alloc_tensor(Tensor::from_f64(out), Origin::Graph(g))
    }

    fn all_pairs_overlap(
        &mut self,
        g: Handle,
        spec: PairSpec,
        metric: OverlapMetric,
    ) -> Result<Handle, FnError> {
        let graph = Arc::clone(self.table.get_graph(g)?);
        let n = graph.vertex_count();
        // Build every undirected neighbourhood once (sorted, deduped out ∪ in).
        let nbrs: Vec<Vec<u32>> = (0..n as u32)
            .map(|u| {
                let mut ns: Vec<u32> = graph.out_neighbors(u).to_vec();
                if graph.has_reverse() {
                    ns.extend_from_slice(graph.in_neighbors(u));
                }
                ns.sort_unstable();
                ns.dedup();
                ns
            })
            .collect();
        // Charge the neighbourhood build (Σ deg) plus each pair's intersection.
        let mut charged: u64 = nbrs.iter().map(|x| x.len() as u64).sum();
        let aa_weight: Option<Vec<f64>> = if matches!(metric, OverlapMetric::AdamicAdar) {
            Some(
                nbrs.iter()
                    .map(|ns| {
                        let d = ns.len() as f64;
                        if d > 1.0 { 1.0 / d.ln() } else { 0.0 }
                    })
                    .collect(),
            )
        } else {
            None
        };
        // Each adjacent undirected pair (u < v) appears once: v ∈ N(u) with v > u.
        let (mut src, mut dst, mut val) = (Vec::new(), Vec::new(), Vec::new());
        for u in 0..n as u32 {
            for &v in &nbrs[u as usize] {
                if v > u {
                    charged += (nbrs[u as usize].len() + nbrs[v as usize].len()) as u64;
                    let value = overlap_value(
                        &nbrs[u as usize],
                        &nbrs[v as usize],
                        metric,
                        aa_weight.as_deref(),
                    );
                    src.push(u);
                    dst.push(v);
                    val.push(value);
                }
            }
        }
        self.charge(charged.max(n as u64))?;

        if let PairSpec::TopKCandidates(k) = spec {
            // Rank by descending value, tie-break by ascending (src, dst).
            let mut order: Vec<usize> = (0..val.len()).collect();
            order.sort_by(|&a, &b| {
                val[b]
                    .partial_cmp(&val[a])
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| (src[a], dst[a]).cmp(&(src[b], dst[b])))
            });
            order.truncate(k as usize);
            let s2 = order.iter().map(|&i| src[i]).collect();
            let d2 = order.iter().map(|&i| dst[i]).collect();
            let v2 = order.iter().map(|&i| val[i]).collect();
            return self.alloc_pairs(PairList::new(s2, d2, v2), Origin::Graph(g));
        }
        self.alloc_pairs(PairList::new(src, dst, val), Origin::Graph(g))
    }

    fn emit_pairs(&mut self, pairs: Handle) -> Result<(), FnError> {
        self.refuse_emit_in_record("emit_pairs")?;
        // Copy the columns out before the `&self` slot→Vid translation below.
        let (src, dst, val, origin) = {
            let p = self.table.get_pairs(pairs)?;
            (
                p.src().to_vec(),
                p.dst().to_vec(),
                p.val().to_vec(),
                p.origin(),
            )
        };
        self.charge(val.len() as u64)?;
        let mut out = Vec::with_capacity(val.len());
        for i in 0..val.len() {
            let s = self.slot_to_vid_in(src[i], origin)?;
            let d = self.slot_to_vid_in(dst[i], origin)?;
            #[expect(clippy::cast_possible_wrap, reason = "Cypher vids fit i64 in practice")]
            out.push((s.as_u64() as i64, d.as_u64() as i64, val[i]));
        }
        self.emitted_pairs = out;
        Ok(())
    }

    fn next_bucket(&mut self, dist: Handle, delta: f64, bucket: u32) -> Result<Handle, FnError> {
        let origin = self.table.get_tensor(dist)?.origin();
        let t = self.table.get_tensor(dist)?;
        if t.is_i64() {
            return Err(error::shape_mismatch(
                "next_bucket requires an f64 distance map",
            ));
        }
        if delta.is_nan() || delta <= 0.0 {
            return Err(error::shape_mismatch("next_bucket delta must be positive"));
        }
        let lo = f64::from(bucket) * delta;
        let hi = lo + delta;
        let n = t.len();
        let mut set = VertexSet::with_capacity(n);
        for (i, &d) in t.values().iter().enumerate() {
            if d.is_finite() && d >= lo && d < hi {
                #[expect(
                    clippy::cast_possible_truncation,
                    reason = "index bounded by tensor length which fits u32"
                )]
                set.insert(i as u32);
            }
        }
        self.charge(n as u64)?;
        self.alloc_set(set, origin)
    }
}

/// Branchless sorted-slice intersection size (mirrors `triangle_count`).
fn intersect_sorted_len(a: &[u32], b: &[u32]) -> usize {
    let (mut i, mut j, mut count) = (0usize, 0usize, 0usize);
    while i < a.len() && j < b.len() {
        let (va, vb) = (a[i], b[j]);
        let le = va <= vb;
        let ge = va >= vb;
        count += usize::from(le && ge);
        i += usize::from(le);
        j += usize::from(ge);
    }
    count
}

/// Computes a single [`OverlapMetric`] between two sorted neighbour slices.
///
/// Shared by the single-source `neighborhood_overlap` and the all-pairs kernel.
/// `aa_weight` (indexed by slot) must be provided iff `metric` is
/// [`OverlapMetric::AdamicAdar`].
fn overlap_value(
    u_nbrs: &[u32],
    v_nbrs: &[u32],
    metric: OverlapMetric,
    aa_weight: Option<&[f64]>,
) -> f64 {
    let overlap = intersect_sorted_len(u_nbrs, v_nbrs) as f64;
    let (du, dv) = (u_nbrs.len() as f64, v_nbrs.len() as f64);
    match metric {
        OverlapMetric::Count => overlap,
        OverlapMetric::Jaccard => {
            let union = du + dv - overlap;
            if union == 0.0 { 0.0 } else { overlap / union }
        }
        OverlapMetric::Overlap => {
            let m = du.min(dv);
            if m == 0.0 { 0.0 } else { overlap / m }
        }
        OverlapMetric::Cosine => {
            let d = (du * dv).sqrt();
            if d == 0.0 { 0.0 } else { overlap / d }
        }
        OverlapMetric::AdamicAdar => intersect_sorted_weight(
            u_nbrs,
            v_nbrs,
            aa_weight.expect("aa_weight required for AdamicAdar"),
        ),
    }
}

/// Sums `weight[w]` over the sorted-slice intersection — the Adamic-Adar core.
///
/// `a` and `b` are sorted slot slices; `weight` is indexed by slot. Each shared
/// element `w` contributes `weight[w]` (for Adamic-Adar, `1 / ln(deg(w))`).
fn intersect_sorted_weight(a: &[u32], b: &[u32], weight: &[f64]) -> f64 {
    let (mut i, mut j, mut acc) = (0usize, 0usize, 0.0f64);
    while i < a.len() && j < b.len() {
        let (va, vb) = (a[i], b[j]);
        if va == vb {
            acc += weight[va as usize];
            i += 1;
            j += 1;
        } else if va < vb {
            i += 1;
        } else {
            j += 1;
        }
    }
    acc
}

/// The mutable-arena kernel catalog (`graph-arena@1`, proposal §5.1 / §13).
///
/// Kept separate from [`GraphCompute`] rather than bolted onto it: that trait is
/// already 44 methods, and the split marks the real boundary — these kernels
/// operate on session-local *synthetic* structure a guest grows, not on the
/// immutable projection read from the store.
///
/// Every operand is a handle or a small scalar; no batch or column data crosses
/// the boundary (design P2). Every kernel charges the full native work it does,
/// with no discount for batching (design P5) — batching amortizes the crossing,
/// never the meter.
pub trait GraphArenaCompute {
    /// Creates an arena sized for `capacity` slots with `branching` child slack.
    ///
    /// # Errors
    /// `0x86E` for a zero or overflowing bound; `0x864` if the backing arrays
    /// would exceed the session arena cap.
    fn arena_new(&mut self, capacity: u32, branching: u32) -> Result<Handle, FnError>;

    /// Bump-allocates `count` slots, returning their ids as an `i64` tensor.
    ///
    /// # Errors
    /// `0x864` when the request would exceed the arena's capacity.
    fn arena_alloc(&mut self, arena: Handle, count: u32) -> Result<Handle, FnError>;

    /// Links each `kids[i]` as a child of `parents[i]`.
    ///
    /// # Errors
    /// `0x862` if the two tensors differ in length; `0x86E` for an out-of-range
    /// slot; `0x864` when a parent's child run is already full.
    fn arena_link(&mut self, arena: Handle, parents: Handle, kids: Handle) -> Result<(), FnError>;

    /// Adds a zero-filled `[capacity]` state column, returning its index.
    ///
    /// # Errors
    /// `0x864` when the column would exceed the session arena cap.
    fn arena_column(&mut self, arena: Handle) -> Result<i64, FnError>;

    /// The children of every slot in `roots`, concatenated.
    ///
    /// This is what makes guest scoring candidate-scoped rather than
    /// whole-column: the guest computes over `O(roots x branching)` entries
    /// instead of `O(capacity)`. §12.7 measured whole-column scoring costing
    /// **6.07x** the descent it feeds.
    ///
    /// # Errors
    /// `0x86E` for an out-of-range root.
    fn arena_candidates(&mut self, arena: Handle, roots: Handle) -> Result<Handle, FnError>;

    /// Gathers `column` at `slots` into a compact `f64` tensor.
    ///
    /// # Errors
    /// `0x86E` for an unknown column or an out-of-range slot.
    fn arena_gather(
        &mut self,
        arena: Handle,
        column: u32,
        slots: Handle,
    ) -> Result<Handle, FnError>;

    /// Scatters `values` into `column` at `slots`.
    ///
    /// # Errors
    /// `0x862` if `slots` and `values` differ in length; `0x86E` for an unknown
    /// column or an out-of-range slot.
    fn arena_scatter(
        &mut self,
        arena: Handle,
        column: u32,
        slots: Handle,
        values: Handle,
    ) -> Result<(), FnError>;

    /// Adds `deltas[i]` to `value_col` along the full root path of every
    /// `leaves[i]` — the MCTS value-backup primitive.
    ///
    /// Where [`arena_scatter`](Self::arena_scatter) writes only the leaf,
    /// `arena_backup` propagates each leaf's delta to all its ancestors up to the
    /// root, so a guest can run a general-depth UCT/PUCT value backup natively
    /// (not just a depth-1 bandit). Pair it with the leaves
    /// [`arena_descend`](Self::arena_descend) returns.
    ///
    /// # Errors
    /// `0x862` if `leaves` and `deltas` differ in length; `0x86E` for an unknown
    /// column or an out-of-range leaf.
    fn arena_backup(
        &mut self,
        arena: Handle,
        value_col: u32,
        leaves: Handle,
        deltas: Handle,
    ) -> Result<(), FnError>;

    /// Descends from each root to a leaf, choosing the best-scoring child.
    ///
    /// Applies one visit and the virtual loss `vloss` at every step, in the
    /// loop — see [`GraphArena::descend`] for why that is mandatory rather than
    /// an optimization.
    ///
    /// # Errors
    /// `0x86E` for an unknown column, an out-of-range root, or `score == visit`.
    fn arena_descend(
        &mut self,
        arena: Handle,
        roots: Handle,
        score: u32,
        visit: u32,
        maximize: bool,
        vloss: f64,
    ) -> Result<Handle, FnError>;

    /// Allocates `fanout` children for every slot in `parents` and links them.
    ///
    /// The tree-growth primitive. Without it a guest cannot grow structure at
    /// all: [`arena_link`](Self::arena_link) needs two tensors of slot ids, and
    /// no kernel lets a guest *construct* one — `arena_alloc` returns a flat
    /// list with no parent association. Expansion is also the operation a search
    /// actually performs, so fusing allocate-and-link is the coarse-grained
    /// shape (design P3) rather than a convenience.
    ///
    /// Returns the new child slots, in parent order.
    ///
    /// # Errors
    /// `0x864` if the expansion would exceed the arena's capacity or a parent's
    /// branching limit; `0x86E` for an out-of-range parent.
    fn arena_expand(
        &mut self,
        arena: Handle,
        parents: Handle,
        fanout: u32,
    ) -> Result<Handle, FnError>;

    /// Compacts the arena into an immutable graph handle.
    ///
    /// This is what makes the **whole** `graph-compute@1` kernel library apply
    /// to synthetic structure (proposal §13.2 phase 4): the result is an
    /// ordinary [`GraphProjection`] behind an ordinary `Graph` handle, so
    /// PageRank, components, BFS and the rest operate on a guest-grown tree
    /// exactly as they do on a stored projection.
    ///
    /// It is a **snapshot**, not a view: freezing copies. That is deliberate —
    /// the kernels assume a graph that cannot change underneath them, and the
    /// arena is by definition mutable. Later growth does not affect a handle
    /// already frozen.
    ///
    /// # Errors
    /// `0x861` if the handle is not an arena; `0x864` if the compacted copy
    /// would exceed the session arena cap.
    fn arena_freeze(&mut self, arena: Handle) -> Result<Handle, FnError>;

    /// Copies a projection's topology into an **empty** arena.
    ///
    /// The missing half of dynamic populations. `arena_expand` grows structure
    /// from nothing, and `arena_freeze` turns it back into a graph — but a guest
    /// simulating births and deaths over an *existing* network had no way to get
    /// that network into the arena in the first place, so newborns could hold
    /// state and never have neighbours.
    ///
    /// Slot `i` of the arena becomes slot `i` of `g`, which is why the arena must
    /// be empty: seeding a partly-used arena would silently break that
    /// correspondence, and with it `arena_freeze`'s equivalence to `g`'s index
    /// space. Newborns allocated afterwards take slots `V..`, so they extend the
    /// vertex set rather than colliding with it.
    ///
    /// Returns the `[V]` slot-id tensor for the imported vertices, keyed to the
    /// arena. Charges `O(V + E)`.
    ///
    /// # Errors
    /// `0x86E` if the arena is non-empty or its `branching` is below the
    /// projection's maximum out-degree (naming the value needed); `0x864` if the
    /// arena's capacity cannot hold `g`'s vertices.
    fn arena_seed(&mut self, arena: Handle, g: Handle) -> Result<Handle, FnError>;
}

/// Reads a handle as a tensor of slot ids, accepting either backing type.
///
/// `arena_alloc` mints `i64` tensors, but a guest may well have built its root
/// list with `f64`-producing kernels; rejecting that would be a papercut with no
/// safety benefit, since both are bounds-checked against the arena below.
fn slot_ids(t: &Tensor) -> Vec<u32> {
    match t.values_i64() {
        Some(v) => v
            .iter()
            .map(|&x| u32::try_from(x).unwrap_or(u32::MAX))
            .collect(),
        None => t
            .as_f64_vec()
            .iter()
            .map(|&x| {
                if x >= 0.0 && x <= f64::from(u32::MAX) {
                    #[expect(
                        clippy::cast_possible_truncation,
                        clippy::cast_sign_loss,
                        reason = "range-checked immediately above"
                    )]
                    let v = x as u32;
                    v
                } else {
                    u32::MAX
                }
            })
            .collect(),
    }
}

impl GraphArenaCompute for AlgoSession {
    fn arena_new(&mut self, capacity: u32, branching: u32) -> Result<Handle, FnError> {
        // Charge the zeroing work and reserve the backing arrays before they
        // are allocated: the sizes are the guest's.
        self.charge(u64::from(capacity))?;
        self.reserve(GraphArena::bytes_for(capacity, branching))?;
        let arena = GraphArena::new(capacity, branching)?;
        Ok(self.table.insert_arena(arena))
    }

    fn arena_alloc(&mut self, arena: Handle, count: u32) -> Result<Handle, FnError> {
        self.charge(u64::from(count))?;
        let slots = self.table.get_arena_mut(arena)?.alloc(count)?;
        let ids: Vec<i64> = slots.iter().map(|&s| i64::from(s)).collect();
        self.alloc_tensor(Tensor::from_i64(ids), Origin::Arena(arena))
    }

    fn arena_link(&mut self, arena: Handle, parents: Handle, kids: Handle) -> Result<(), FnError> {
        let ps = slot_ids(self.table.get_tensor(parents)?);
        let ks = slot_ids(self.table.get_tensor(kids)?);
        if ps.len() != ks.len() {
            return Err(error::shape_mismatch(
                "arena_link requires parent and child lists of equal length",
            ));
        }
        self.charge(ps.len() as u64)?;
        let a = self.table.get_arena_mut(arena)?;
        for (&p, &k) in ps.iter().zip(ks.iter()) {
            a.link(p, k)?;
        }
        Ok(())
    }

    fn arena_column(&mut self, arena: Handle) -> Result<i64, FnError> {
        let bytes = self.table.get_arena(arena)?.column_bytes();
        let capacity = self.table.get_arena(arena)?.capacity();
        self.charge(u64::from(capacity))?;
        self.reserve(bytes)?;
        Ok(i64::from(self.table.get_arena_mut(arena)?.column_new()))
    }

    fn arena_candidates(&mut self, arena: Handle, roots: Handle) -> Result<Handle, FnError> {
        let rs = slot_ids(self.table.get_tensor(roots)?);
        let a = self.table.get_arena(arena)?;
        for &r in &rs {
            a.check_slot(r)?;
        }
        let mut out: Vec<i64> = Vec::new();
        for &r in &rs {
            out.extend(a.children(r).iter().map(|&c| i64::from(c)));
        }
        // Charge per candidate produced, plus per root scanned.
        let work = out.len() as u64 + rs.len() as u64;
        self.charge(work)?;
        self.alloc_tensor(Tensor::from_i64(out), Origin::Arena(arena))
    }

    fn arena_gather(
        &mut self,
        arena: Handle,
        column: u32,
        slots: Handle,
    ) -> Result<Handle, FnError> {
        let ss = slot_ids(self.table.get_tensor(slots)?);
        self.charge(ss.len() as u64)?;
        let a = self.table.get_arena(arena)?;
        let col = a.column(column)?;
        let mut out = Vec::with_capacity(ss.len());
        for &s in &ss {
            a.check_slot(s)?;
            out.push(col[s as usize]);
        }
        self.alloc_tensor(Tensor::from_f64(out), Origin::Arena(arena))
    }

    fn arena_scatter(
        &mut self,
        arena: Handle,
        column: u32,
        slots: Handle,
        values: Handle,
    ) -> Result<(), FnError> {
        let ss = slot_ids(self.table.get_tensor(slots)?);
        let vs = self.table.get_tensor(values)?.as_f64_vec();
        if ss.len() != vs.len() {
            return Err(error::shape_mismatch(
                "arena_scatter requires slot and value lists of equal length",
            ));
        }
        self.charge(ss.len() as u64)?;
        let a = self.table.get_arena_mut(arena)?;
        for &s in &ss {
            a.check_slot(s)?;
        }
        let col = a.column_mut(column)?;
        for (&s, &v) in ss.iter().zip(vs.iter()) {
            col[s as usize] = v;
        }
        Ok(())
    }

    fn arena_backup(
        &mut self,
        arena: Handle,
        value_col: u32,
        leaves: Handle,
        deltas: Handle,
    ) -> Result<(), FnError> {
        let ls = slot_ids(self.table.get_tensor(leaves)?);
        let ds = self.table.get_tensor(deltas)?.as_f64_vec();
        // Charge one slot per leaf up front (fail fast if the budget is already
        // drained), then the ancestor walk after — mirroring arena_descend's
        // split of the root charge from the inspected-children charge.
        self.charge(ls.len() as u64)?;
        let visited = self
            .table
            .get_arena_mut(arena)?
            .backup(value_col, &ls, &ds)?;
        self.charge(visited.saturating_sub(ls.len() as u64))?;
        Ok(())
    }

    fn arena_descend(
        &mut self,
        arena: Handle,
        roots: Handle,
        score: u32,
        visit: u32,
        maximize: bool,
        vloss: f64,
    ) -> Result<Handle, FnError> {
        let rs = slot_ids(self.table.get_tensor(roots)?);
        // Charge the roots up front, then the children actually inspected. A
        // batched descent therefore costs exactly what the same descents would
        // cost issued one at a time (design P5).
        self.charge(rs.len() as u64)?;
        let (leaves, inspected) = self
            .table
            .get_arena_mut(arena)?
            .descend(&rs, score, visit, maximize, vloss)?;
        self.charge(inspected)?;
        let ids: Vec<i64> = leaves.iter().map(|&s| i64::from(s)).collect();
        self.alloc_tensor(Tensor::from_i64(ids), Origin::Arena(arena))
    }

    fn arena_expand(
        &mut self,
        arena: Handle,
        parents: Handle,
        fanout: u32,
    ) -> Result<Handle, FnError> {
        let ps = slot_ids(self.table.get_tensor(parents)?);
        let total = ps.len() as u64 * u64::from(fanout);
        self.charge(total)?;
        let a = self.table.get_arena_mut(arena)?;
        for &p in &ps {
            a.check_slot(p)?;
        }
        let mut out: Vec<i64> = Vec::with_capacity(ps.len() * fanout as usize);
        for &p in &ps {
            let kids = a.alloc(fanout)?;
            for &k in &kids {
                a.link(p, k)?;
            }
            out.extend(kids.iter().map(|&k| i64::from(k)));
        }
        self.alloc_tensor(Tensor::from_i64(out), Origin::Arena(arena))
    }

    fn arena_seed(&mut self, arena: Handle, g: Handle) -> Result<Handle, FnError> {
        let graph = Arc::clone(self.table.get_graph(g)?);
        let n = graph.vertex_count();
        {
            let a = self.table.get_arena(arena)?;
            if !a.is_empty() {
                return Err(error::arg_validation(format!(
                    "arena_seed requires an empty arena so slot i of the arena is \
                     slot i of the projection; this one already holds {} slots",
                    a.len()
                )));
            }
            // Check the fan-out up front: `link` would otherwise fail partway
            // through, leaving a half-imported arena the guest cannot inspect.
            let max_degree = (0..n as u32)
                .map(|u| graph.out_degree(u))
                .max()
                .unwrap_or(0);
            if max_degree > a.branching() {
                return Err(error::arg_validation(format!(
                    "arena_seed: the projection has a vertex of out-degree {max_degree} \
                     but the arena's branching is {}; create it with \
                     arena_new(capacity, {max_degree})",
                    a.branching()
                )));
            }
        }
        self.charge(n as u64 + graph.edge_count() as u64)?;

        #[expect(
            clippy::cast_possible_truncation,
            reason = "vertex count is bounded by the projection, which fits u32"
        )]
        let count = n as u32;
        let slots = self.table.get_arena_mut(arena)?.alloc(count)?;
        {
            let a = self.table.get_arena_mut(arena)?;
            for u in 0..count {
                for &v in graph.out_neighbors(u) {
                    a.link(u, v)?;
                }
            }
        }
        let ids: Vec<i64> = slots.iter().map(|&s| i64::from(s)).collect();
        self.alloc_tensor(Tensor::from_i64(ids), Origin::Arena(arena))
    }

    fn arena_freeze(&mut self, arena: Handle) -> Result<Handle, FnError> {
        let a = self.table.get_arena(arena)?;
        let n = a.len() as usize;
        let (offsets, neighbors) = a.freeze_csr();
        // Charge the compaction as the O(V+E) copy it is.
        self.charge(n as u64 + neighbors.len() as u64)?;

        let mut edges: Vec<(u32, u32, f64)> = Vec::with_capacity(neighbors.len());
        for slot in 0..n {
            let (lo, hi) = (offsets[slot] as usize, offsets[slot + 1] as usize);
            for &dst in &neighbors[lo..hi] {
                #[expect(clippy::cast_possible_truncation, reason = "slot count is a u32")]
                let src = slot as u32;
                edges.push((src, dst, 1.0));
            }
        }
        let projection = GraphProjection::from_dense_edges(n, &edges, false, true);
        let bytes = projection.memory_size();
        self.reserve(bytes)?;
        let frozen = self.table.insert_graph(Arc::new(projection));
        self.frozen_from.push((frozen, arena, bytes));
        Ok(frozen)
    }
}

#[cfg(test)]
impl AlgoSession {
    /// Test-only: inserts a tensor so a differential test can build operands
    /// without going through a kernel that would also charge work.
    pub(crate) fn alloc_tensor_for_test(&mut self, t: Tensor) -> Result<Handle, FnError> {
        self.alloc_tensor(t, Origin::Untracked)
    }

    /// Test-only: reads back a tensor result.
    pub(crate) fn tensor_for_test(&self, h: Handle) -> Result<&Tensor, FnError> {
        self.table.get_tensor(h)
    }

    /// Test-only: reads a whole arena state column, for oracle comparison.
    pub(crate) fn arena_column_for_test(&self, a: Handle, col: u32) -> Result<Vec<f64>, FnError> {
        self.table.get_arena(a)?.column(col).map(<[f64]>::to_vec)
    }
}

#[cfg(test)]
impl AlgoSession {
    /// Test-only: native-work units spent, for metering invariants.
    pub(crate) fn spent_for_test(&self) -> u64 {
        self.budget.spent()
    }
}
