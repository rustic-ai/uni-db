// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Per-query execution counters.
//!
//! These exist to answer one question about a single query: **which execution
//! path did it actually take?** That is the question a differential-query-plans
//! oracle has to answer before it can claim a comparison was meaningful — see
//! `docs/proposals/test_harness_implementation_plan_2026-08-12.md` — and it is
//! also the question a human debugging "why is this slow" asks first.
//!
//! # Why a shared counter object rather than a metrics facade
//!
//! `uni-store` already emits `metrics`-crate counters on the write path, but
//! those route to a **process-global** recorder with no in-process reader in
//! library code. They cannot be attributed to one query, which is exactly what is
//! needed here: two queries running concurrently must not pollute each other's
//! counts.
//!
//! So this is an `Arc<QueryCounters>` created once per query and threaded down
//! through the three carriers that already cross the relevant layer boundaries:
//! [`QueryContext`](super::context::QueryContext) into storage,
//! `ScanRequest` into the backend, and `GraphExecutionContext` into the
//! DataFusion operators.
//!
//! # Counting granularity
//!
//! Every increment site adds a **batch's worth** of rows or counts one scan —
//! never one row at a time. A relaxed atomic add per batch is negligible against
//! the work of producing the batch, which is why these are always on rather than
//! hidden behind a config flag.
//!
//! # Why not the loom/shuttle atomic shim
//!
//! The crate-private `runtime::sync` module aliases `AtomicU64` to loom's or
//! shuttle's instrumented twin
//! so the OCC commit core can be model-checked. These counters are pure
//! statistics and are not part of that core; routing them through the shim would
//! make every query construct model-instrumented state, which loom forbids
//! outside a model closure. Plain `std` atomics are the correct choice here.

use std::sync::atomic::{AtomicU64, Ordering};

/// Counters accumulated while a single query executes.
///
/// All methods take `&self` and use `Ordering::Relaxed`: these are statistics,
/// never synchronization. A count read after execution completes is exact
/// because the read happens-after every increment via the executor's own
/// completion, not because of the ordering on any individual add.
#[derive(Debug, Default)]
pub struct QueryCounters {
    l0_rows: AtomicU64,
    storage_rows: AtomicU64,
    rows_scanned: AtomicU64,
    branch_scans: AtomicU64,
    snapshot_reads: AtomicU64,
    index_scans: AtomicU64,
    index_comparisons: AtomicU64,
    lance_iops: AtomicU64,
    scans_reported: AtomicU64,
    vector_index_scans: AtomicU64,
    fts_index_scans: AtomicU64,
    searches_reported: AtomicU64,
    subquery_executions: AtomicU64,
    physical_plans: AtomicU64,
    planning_nanos: AtomicU64,
    rewrites_declined: AtomicU64,
    /// The reasons behind `rewrites_declined`, one count per reason code.
    declined_reasons: std::sync::Mutex<std::collections::BTreeMap<&'static str, u64>>,
    shortest_path_searches: AtomicU64,
    shortest_path_adjacency_reads: AtomicU64,
    /// Bytes currently reserved from the query's DataFusion memory pools.
    reserved_bytes: AtomicU64,
    /// High-water mark of `reserved_bytes`.
    peak_reserved_bytes: AtomicU64,
}

/// Which kind of index a search consulted.
///
/// Kept separate from the scalar counters rather than folded into
/// [`QueryCounters::index_scans`]: that field means "a `ScanRequest`-based Lance
/// scan reported index activity" and is a public metric, so widening it would
/// silently change the meaning of every existing assertion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchKind {
    /// Approximate nearest-neighbour over a vector index.
    Vector,
    /// Full-text search over an inverted index.
    FullText,
}

impl QueryCounters {
    /// A fresh, all-zero counter set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Records `n` rows served from an L0 buffer (in-memory, unflushed).
    pub fn add_l0_rows(&self, n: usize) {
        self.l0_rows.fetch_add(n as u64, Ordering::Relaxed);
    }

    /// Records `n` rows served from L1 / Lance storage.
    pub fn add_storage_rows(&self, n: usize) {
        self.storage_rows.fetch_add(n as u64, Ordering::Relaxed);
    }

    /// Records `n` rows examined by a scan, before filtering and projection.
    pub fn add_rows_scanned(&self, n: usize) {
        self.rows_scanned.fetch_add(n as u64, Ordering::Relaxed);
    }

    /// Records that a scan **executed** against a fork's Lance branch.
    ///
    /// This must only be called where the branch read actually happens, never
    /// where a branch is merely selected: `BranchedBackend` resolves a branch per
    /// call and falls back to primary when the table has none, so a session with
    /// fork scope active can still read primary. A counter incremented at
    /// selection time would report a fork read that never occurred.
    pub fn add_branch_scan(&self) {
        self.branch_scans.fetch_add(1, Ordering::Relaxed);
    }

    /// Records that a read **executed** against a pinned snapshot version.
    ///
    /// Same rule as [`Self::add_branch_scan`]: increment where the version
    /// filter is applied, not where the pin is configured.
    pub fn add_snapshot_read(&self) {
        self.snapshot_reads.fetch_add(1, Ordering::Relaxed);
    }

    /// Records one completed Lance scan and what its executed plan reported
    /// about index work.
    ///
    /// Called from the scanner's execution-stats callback, which Lance invokes
    /// after walking the metrics of the plan it actually ran — so this observes
    /// execution, never configuration. `comparisons` is Lance's
    /// `index_comparisons`; `consulted` is whether the plan reported any index
    /// activity at all.
    ///
    /// Always bumps [`Self::scans_reported`], including when nothing was
    /// consulted. That is the point: it is the denominator that makes a zero in
    /// [`Self::index_scans`] mean something.
    pub fn add_lance_scan(&self, consulted: bool, comparisons: usize, iops: usize) {
        self.scans_reported.fetch_add(1, Ordering::Relaxed);
        if consulted {
            self.index_scans.fetch_add(1, Ordering::Relaxed);
        }
        self.index_comparisons
            .fetch_add(comparisons as u64, Ordering::Relaxed);
        self.lance_iops.fetch_add(iops as u64, Ordering::Relaxed);
    }

    /// Records one vector or full-text search and whether it consulted an index.
    ///
    /// Always bumps [`Self::searches_reported`], including when no index was
    /// consulted — the same denominator role [`Self::scans_reported`] plays for
    /// scans. Without it, a zero cannot be told apart from "no search ran" or
    /// "the callback was never wired".
    pub fn add_search(&self, kind: SearchKind, consulted: bool) {
        self.searches_reported.fetch_add(1, Ordering::Relaxed);
        if consulted {
            match kind {
                SearchKind::Vector => self.vector_index_scans.fetch_add(1, Ordering::Relaxed),
                SearchKind::FullText => self.fts_index_scans.fetch_add(1, Ordering::Relaxed),
            };
        }
    }

    /// Vector searches that consulted a vector index.
    ///
    /// Nonzero proves an ANN index was searched. Zero with
    /// [`Self::searches_reported`] nonzero proves one was not — the search ran
    /// brute force. Zero with `searches_reported` zero proves only that no
    /// search executed.
    pub fn vector_index_scans(&self) -> u64 {
        self.vector_index_scans.load(Ordering::Relaxed)
    }

    /// Full-text searches that consulted an inverted index.
    pub fn fts_index_scans(&self) -> u64 {
        self.fts_index_scans.load(Ordering::Relaxed)
    }

    /// Vector and full-text searches that reported at all — the denominator for
    /// the two counters above.
    pub fn searches_reported(&self) -> u64 {
        self.searches_reported.load(Ordering::Relaxed)
    }

    /// Rows served from L0.
    pub fn l0_rows(&self) -> u64 {
        self.l0_rows.load(Ordering::Relaxed)
    }

    /// Rows served from L1 / Lance storage.
    pub fn storage_rows(&self) -> u64 {
        self.storage_rows.load(Ordering::Relaxed)
    }

    /// Rows examined by scans.
    pub fn rows_scanned(&self) -> u64 {
        self.rows_scanned.load(Ordering::Relaxed)
    }

    /// Scans executed against a fork branch.
    pub fn branch_scans(&self) -> u64 {
        self.branch_scans.load(Ordering::Relaxed)
    }

    /// Reads executed against a pinned snapshot.
    pub fn snapshot_reads(&self) -> u64 {
        self.snapshot_reads.load(Ordering::Relaxed)
    }

    /// Lance scans whose executed plan reported index work.
    ///
    /// **Nonzero proves an index was searched. Zero does not prove one was
    /// not.** Lance's `indices_loaded` counts index *loads from storage* and is
    /// documented not to fire when the index is already in memory, and a BTree
    /// lookup whose key falls outside every page range reports zero
    /// comparisons. Read this as a positive signal only.
    pub fn index_scans(&self) -> u64 {
        self.index_scans.load(Ordering::Relaxed)
    }

    /// Sum of Lance's `index_comparisons` over the scans in this query.
    ///
    /// A work proxy whose unit depends on the index type, so the magnitude is
    /// never worth asserting exactly — only its presence or absence.
    pub fn index_comparisons(&self) -> u64 {
        self.index_comparisons.load(Ordering::Relaxed)
    }

    /// Storage I/O operations Lance performed across the scans in this query.
    ///
    /// Measured to fall with the number of fragments a table holds — about five
    /// per fragment on a full scan — which is what makes it a witness that a
    /// compaction changed how a query executed, and not merely that one ran.
    ///
    /// It counts *physical* reads, so it is sensitive to caching in a way the
    /// row counters are not. Today every scan opens a fresh `Dataset`, so it is
    /// stable; a future dataset cache would shrink it on a warm read, exactly as
    /// one already would for `indices_loaded`. A consumer that needs "did this
    /// query touch storage at all" should not use this.
    pub fn lance_iops(&self) -> u64 {
        self.lance_iops.load(Ordering::Relaxed)
    }

    /// Lance scans for which the execution-stats callback fired at all.
    ///
    /// The anti-vacuity denominator. Without it, `index_scans == 0` is
    /// ambiguous between *no scan ran*, *a scan consulted no index*, and *the
    /// callback was never wired* — so a negative assertion would be satisfied
    /// by the very regression it exists to catch. Assert this is nonzero in the
    /// same breath as asserting `index_scans` is zero.
    pub fn scans_reported(&self) -> u64 {
        self.scans_reported.load(Ordering::Relaxed)
    }

    /// Records one execution of a correlated sub-plan.
    ///
    /// Raised by every per-row subquery path: `EXISTS {}` / `COUNT {}` /
    /// `COLLECT {}` evaluated per outer row (per-source executions included),
    /// a correlated `CALL {}` per outer row it does not answer from its read
    /// cache, and the per-row pattern-comprehension fallback. A subquery
    /// planned as a join executes once and raises nothing here. The count is
    /// the shape of that cost:
    /// for a comprehension whose value does not depend on the outer row, every
    /// execution after the first recomputes an identical answer, so a count
    /// that grows with the row count *is* the defect (#206).
    pub fn add_subquery_execution(&self) {
        self.subquery_executions.fetch_add(1, Ordering::Relaxed);
    }

    /// Sub-plan executions performed by per-row expression fallbacks.
    pub fn subquery_executions(&self) -> u64 {
        self.subquery_executions.load(Ordering::Relaxed)
    }

    /// Records one physical plan built, and the wall time it took.
    ///
    /// Raised by every `HybridPhysicalPlanner::plan` call that carries these
    /// counters: the query's own plan, and each sub-plan built at execution
    /// time — a correlated subquery's body once per outer row, a Locy clause
    /// body once per fixpoint iteration. The count is what makes a per-row or
    /// per-iteration re-plan visible; the time is what it costs.
    pub fn add_physical_plan(&self, elapsed: std::time::Duration) {
        self.physical_plans.fetch_add(1, Ordering::Relaxed);
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.planning_nanos.fetch_add(nanos, Ordering::Relaxed);
    }

    /// Records one optimizer rewrite that was tried and declined, and why.
    ///
    /// `reason` is a stable code (`rewrite.reason`), the same one EXPLAIN
    /// reports. A rewrite that falls back to a slower plan used to do so with
    /// no trace at all, so a shape that should have been a join and ran per
    /// row was indistinguishable from one that never had a rewrite (K4).
    pub fn add_rewrite_declined(&self, reason: &'static str) {
        self.rewrites_declined.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut by_reason) = self.declined_reasons.lock() {
            *by_reason.entry(reason).or_default() += 1;
        }
    }

    /// Optimizer rewrites declined while answering this query.
    pub fn rewrites_declined(&self) -> u64 {
        self.rewrites_declined.load(Ordering::Relaxed)
    }

    /// [`Self::rewrites_declined`] broken down by reason code.
    pub fn declined_reasons(&self) -> std::collections::BTreeMap<String, u64> {
        self.declined_reasons
            .lock()
            .map(|m| m.iter().map(|(k, v)| ((*k).to_string(), *v)).collect())
            .unwrap_or_default()
    }

    /// Physical plans built, including execution-time sub-plans.
    pub fn physical_plans(&self) -> u64 {
        self.physical_plans.load(Ordering::Relaxed)
    }

    /// Wall time spent building those plans, in nanoseconds.
    pub fn planning_nanos(&self) -> u64 {
        self.planning_nanos.load(Ordering::Relaxed)
    }

    /// Records one breadth-first search started by a shortest-path operator.
    ///
    /// One per source the operator searches from, however many targets that
    /// search then answers. Rows sharing a source share a search, so a count
    /// that grows with the number of *targets* is a search per row (A8).
    pub fn add_shortest_path_search(&self) {
        self.shortest_path_searches.fetch_add(1, Ordering::Relaxed);
    }

    /// Searches started by shortest-path operators.
    pub fn shortest_path_searches(&self) -> u64 {
        self.shortest_path_searches.load(Ordering::Relaxed)
    }

    /// Records `n` per-vertex adjacency lookups made by a shortest-path
    /// operator.
    ///
    /// One per vertex expanded, per edge type and per direction. Output
    /// building reads none: the search records the edge of every hop, so a
    /// count that grows with the number or length of *emitted* paths rather
    /// than with the vertices searched is output re-reading the adjacency.
    /// Only the shortest-path operator reports this; other traversals do not.
    pub fn add_shortest_path_adjacency_reads(&self, n: u64) {
        self.shortest_path_adjacency_reads
            .fetch_add(n, Ordering::Relaxed);
    }

    /// Adjacency lookups made by shortest-path operators.
    pub fn shortest_path_adjacency_reads(&self) -> u64 {
        self.shortest_path_adjacency_reads.load(Ordering::Relaxed)
    }

    /// Records `n` bytes newly reserved from one of the query's memory pools,
    /// raising the high-water mark if the total now exceeds it.
    ///
    /// Called by the pool wrapper on every successful grow, from every pool the
    /// query builds — its own plan's and each execution-time sub-plan's — so
    /// the running total is what the whole query holds at once, not what one
    /// pool holds.
    pub fn add_reserved_bytes(&self, n: usize) {
        let n = n as u64;
        let now = self.reserved_bytes.fetch_add(n, Ordering::Relaxed) + n;
        self.peak_reserved_bytes.fetch_max(now, Ordering::Relaxed);
    }

    /// Records `n` bytes returned to one of the query's memory pools.
    pub fn sub_reserved_bytes(&self, n: usize) {
        let n = n as u64;
        // Saturating: a shrink is always paired with an earlier grow through
        // the same wrapper, so this never clamps in practice, but a statistic
        // must not wrap to 2^64 if that pairing is ever broken.
        let mut cur = self.reserved_bytes.load(Ordering::Relaxed);
        while let Err(actual) = self.reserved_bytes.compare_exchange_weak(
            cur,
            cur.saturating_sub(n),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            cur = actual;
        }
    }

    /// The most bytes the query held reserved from its memory pools at once.
    ///
    /// This is *reserved* memory: what operators asked the pool for. It is not
    /// RSS. An operator that allocates without reserving is invisible here,
    /// exactly as it is invisible to `max_query_memory`, so this figure is the
    /// one that ceiling is compared against.
    pub fn peak_reserved_bytes(&self) -> u64 {
        self.peak_reserved_bytes.load(Ordering::Relaxed)
    }

    /// Folds another counter set into this one.
    ///
    /// Used where a query fans out into sub-executions that each carry their own
    /// counters (for example a procedure call building its own graph context).
    pub fn merge_from(&self, other: &QueryCounters) {
        self.add_l0_rows(other.l0_rows() as usize);
        self.add_storage_rows(other.storage_rows() as usize);
        self.add_rows_scanned(other.rows_scanned() as usize);
        self.branch_scans
            .fetch_add(other.branch_scans(), Ordering::Relaxed);
        self.snapshot_reads
            .fetch_add(other.snapshot_reads(), Ordering::Relaxed);
        self.index_scans
            .fetch_add(other.index_scans(), Ordering::Relaxed);
        self.index_comparisons
            .fetch_add(other.index_comparisons(), Ordering::Relaxed);
        self.lance_iops
            .fetch_add(other.lance_iops(), Ordering::Relaxed);
        self.scans_reported
            .fetch_add(other.scans_reported(), Ordering::Relaxed);
        self.subquery_executions
            .fetch_add(other.subquery_executions(), Ordering::Relaxed);
        self.vector_index_scans
            .fetch_add(other.vector_index_scans(), Ordering::Relaxed);
        self.fts_index_scans
            .fetch_add(other.fts_index_scans(), Ordering::Relaxed);
        self.searches_reported
            .fetch_add(other.searches_reported(), Ordering::Relaxed);
        self.physical_plans
            .fetch_add(other.physical_plans(), Ordering::Relaxed);
        self.planning_nanos
            .fetch_add(other.planning_nanos(), Ordering::Relaxed);
        self.rewrites_declined
            .fetch_add(other.rewrites_declined(), Ordering::Relaxed);
        if let (Ok(mut mine), Ok(theirs)) =
            (self.declined_reasons.lock(), other.declined_reasons.lock())
        {
            for (reason, n) in theirs.iter() {
                *mine.entry(reason).or_default() += n;
            }
        }
        self.shortest_path_searches
            .fetch_add(other.shortest_path_searches(), Ordering::Relaxed);
        self.add_shortest_path_adjacency_reads(other.shortest_path_adjacency_reads());
        // Every reservation a statement makes goes through its one memory pool,
        // which records into the statement's own set, so the set being merged
        // in (a scan-local one, the only production caller) never holds
        // reservations and this is a no-op there. For two sets that did, the
        // max is a lower bound: their peaks need not have coincided.
        self.peak_reserved_bytes
            .fetch_max(other.peak_reserved_bytes(), Ordering::Relaxed);
    }

    /// Resets every counter to zero, for reuse across executions.
    pub fn reset(&self) {
        self.l0_rows.store(0, Ordering::Relaxed);
        self.storage_rows.store(0, Ordering::Relaxed);
        self.rows_scanned.store(0, Ordering::Relaxed);
        self.branch_scans.store(0, Ordering::Relaxed);
        self.snapshot_reads.store(0, Ordering::Relaxed);
        self.index_scans.store(0, Ordering::Relaxed);
        self.index_comparisons.store(0, Ordering::Relaxed);
        self.lance_iops.store(0, Ordering::Relaxed);
        self.scans_reported.store(0, Ordering::Relaxed);
        self.vector_index_scans.store(0, Ordering::Relaxed);
        self.fts_index_scans.store(0, Ordering::Relaxed);
        self.searches_reported.store(0, Ordering::Relaxed);
        self.subquery_executions.store(0, Ordering::Relaxed);
        self.physical_plans.store(0, Ordering::Relaxed);
        self.planning_nanos.store(0, Ordering::Relaxed);
        self.rewrites_declined.store(0, Ordering::Relaxed);
        if let Ok(mut by_reason) = self.declined_reasons.lock() {
            by_reason.clear();
        }
        self.shortest_path_searches.store(0, Ordering::Relaxed);
        self.shortest_path_adjacency_reads
            .store(0, Ordering::Relaxed);
        self.reserved_bytes.store(0, Ordering::Relaxed);
        self.peak_reserved_bytes.store(0, Ordering::Relaxed);
    }

    /// A by-value copy of every counter, for handing across a crate boundary.
    ///
    /// Named fields rather than a tuple deliberately: the executor snapshot
    /// used to be a positional `(usize, usize, usize, u64, u64)` destructured
    /// at the far end, and with eight counters that is four-plus interchangeable
    /// `u64` slots where a mis-order type-checks and silently mis-assigns one
    /// counter to another — a mistake invisible in review that would surface as
    /// a product bug in whichever lever reads the wrong field.
    pub fn snapshot(&self) -> CounterSnapshot {
        CounterSnapshot {
            l0_rows: self.l0_rows(),
            storage_rows: self.storage_rows(),
            rows_scanned: self.rows_scanned(),
            branch_scans: self.branch_scans(),
            snapshot_reads: self.snapshot_reads(),
            index_scans: self.index_scans(),
            index_comparisons: self.index_comparisons(),
            lance_iops: self.lance_iops(),
            scans_reported: self.scans_reported(),
            vector_index_scans: self.vector_index_scans(),
            fts_index_scans: self.fts_index_scans(),
            searches_reported: self.searches_reported(),
            subquery_executions: self.subquery_executions(),
            physical_plans: self.physical_plans(),
            planning_nanos: self.planning_nanos(),
            rewrites_declined: self.rewrites_declined(),
            shortest_path_searches: self.shortest_path_searches(),
            shortest_path_adjacency_reads: self.shortest_path_adjacency_reads(),
        }
    }
}

/// An immutable, by-value reading of a [`QueryCounters`] set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CounterSnapshot {
    /// Rows served from an L0 buffer.
    pub l0_rows: u64,
    /// Rows served from L1 / Lance storage.
    pub storage_rows: u64,
    /// Rows examined by scans, before filtering and projection.
    pub rows_scanned: u64,
    /// Scans executed against a fork branch.
    pub branch_scans: u64,
    /// Reads executed against a pinned snapshot.
    pub snapshot_reads: u64,
    /// Lance scans whose executed plan reported index work.
    pub index_scans: u64,
    /// Sum of Lance's `index_comparisons` across those scans.
    pub index_comparisons: u64,
    /// Sum of Lance's `iops` across those scans. See
    /// [`QueryCounters::lance_iops`] for what it is and is not good for.
    pub lance_iops: u64,
    /// Lance scans for which the stats callback fired at all.
    pub scans_reported: u64,
    /// Vector searches that consulted a vector index.
    pub vector_index_scans: u64,
    /// Full-text searches that consulted an inverted index.
    pub fts_index_scans: u64,
    /// Vector and full-text searches that reported at all.
    pub searches_reported: u64,
    /// Sub-plan executions performed per outer row by subqueries and
    /// expression fallbacks (#206).
    pub subquery_executions: u64,
    /// Physical plans built, including execution-time sub-plans.
    pub physical_plans: u64,
    /// Wall time spent building those plans, in nanoseconds.
    pub planning_nanos: u64,
    /// Optimizer rewrites tried and declined (see
    /// [`QueryCounters::add_rewrite_declined`]).
    pub rewrites_declined: u64,
    /// Searches started by shortest-path operators.
    pub shortest_path_searches: u64,
    /// Adjacency lookups made by shortest-path operators.
    pub shortest_path_adjacency_reads: u64,
}

#[cfg(test)]
mod tests {
    use super::{QueryCounters, SearchKind};
    use std::sync::Arc;

    #[test]
    fn counters_accumulate_and_reset() {
        let c = QueryCounters::new();
        assert_eq!(c.l0_rows(), 0, "a fresh counter set is zero");
        c.add_l0_rows(3);
        c.add_l0_rows(4);
        c.add_storage_rows(10);
        c.add_rows_scanned(17);
        c.add_branch_scan();
        c.add_snapshot_read();
        assert_eq!(c.l0_rows(), 7);
        assert_eq!(c.storage_rows(), 10);
        assert_eq!(c.rows_scanned(), 17);
        assert_eq!(c.branch_scans(), 1);
        assert_eq!(c.snapshot_reads(), 1);
        c.reset();
        assert_eq!(c.l0_rows(), 0);
        assert_eq!(c.branch_scans(), 0);
    }

    #[test]
    fn counters_are_shared_through_arc() {
        // The whole design depends on clones of the Arc observing one shared set
        // of counts — a clone that forked its state would silently under-report.
        let c = Arc::new(QueryCounters::new());
        let clone = Arc::clone(&c);
        clone.add_l0_rows(5);
        assert_eq!(c.l0_rows(), 5, "an Arc clone must share the counters");
    }

    #[test]
    fn merge_from_sums_both_sides() {
        let a = QueryCounters::new();
        a.add_l0_rows(2);
        a.add_branch_scan();
        let b = QueryCounters::new();
        b.add_l0_rows(3);
        b.add_branch_scan();
        a.merge_from(&b);
        assert_eq!(a.l0_rows(), 5);
        assert_eq!(a.branch_scans(), 2);
    }

    /// A scan that consulted no index still counts as *reported*.
    ///
    /// That separation is the whole point of `scans_reported`: without it a zero
    /// in `index_scans` cannot distinguish "a scan ran and used no index" from
    /// "no scan was ever observed", and every negative assertion built on it
    /// would be satisfied by an unwired callback.
    #[test]
    fn a_scan_without_an_index_still_reports() {
        let c = QueryCounters::new();
        c.add_lance_scan(false, 0, 3);
        assert_eq!(c.index_scans(), 0);
        assert_eq!(c.scans_reported(), 1, "the scan itself must be counted");

        c.add_lance_scan(true, 12, 7);
        assert_eq!(c.index_scans(), 1);
        assert_eq!(c.index_comparisons(), 12);
        assert_eq!(c.scans_reported(), 2);
        // Accumulated across both scans, and independent of `consulted`:
        // physical I/O happens whether or not an index was involved.
        assert_eq!(c.lance_iops(), 10);
    }

    /// Every field must survive `merge_from` and be cleared by `reset`.
    ///
    /// Adding a counter means five edits — field, adder, getter, `merge_from`,
    /// `reset` — and nothing but this test enforces the last two. A counter
    /// missing from `merge_from` silently under-reports whenever a query fans
    /// out into sub-executions; one missing from `reset` leaks across reuse.
    #[test]
    fn every_counter_merges_and_resets() {
        let a = QueryCounters::new();
        let b = QueryCounters::new();
        b.add_l0_rows(1);
        b.add_storage_rows(2);
        b.add_rows_scanned(3);
        b.add_branch_scan();
        b.add_snapshot_read();
        b.add_lance_scan(true, 4, 2);
        b.add_search(SearchKind::Vector, true);
        b.add_search(SearchKind::FullText, true);
        b.add_subquery_execution();
        b.add_physical_plan(std::time::Duration::from_nanos(7));
        b.add_shortest_path_search();
        b.add_shortest_path_adjacency_reads(5);
        b.add_rewrite_declined("decorrelate.key_type");
        a.merge_from(&b);

        let m = a.snapshot();
        assert_eq!(
            m,
            crate::runtime::counters::CounterSnapshot {
                l0_rows: 1,
                storage_rows: 2,
                rows_scanned: 3,
                branch_scans: 1,
                snapshot_reads: 1,
                index_scans: 1,
                index_comparisons: 4,
                lance_iops: 2,
                scans_reported: 1,
                vector_index_scans: 1,
                fts_index_scans: 1,
                searches_reported: 2,
                subquery_executions: 1,
                physical_plans: 1,
                planning_nanos: 7,
                rewrites_declined: 1,
                shortest_path_searches: 1,
                shortest_path_adjacency_reads: 5,
            },
            "a counter is missing from merge_from"
        );
        assert_eq!(
            a.declined_reasons().get("decorrelate.key_type"),
            Some(&1),
            "the per-reason breakdown is missing from merge_from"
        );

        a.reset();
        assert!(a.declined_reasons().is_empty(), "reasons survive reset");
        assert_eq!(
            a.snapshot(),
            crate::runtime::counters::CounterSnapshot::default(),
            "a counter is missing from reset"
        );
    }

    #[test]
    fn reserved_bytes_track_the_concurrent_high_water_mark() {
        let c = QueryCounters::new();
        c.add_reserved_bytes(100);
        c.add_reserved_bytes(50);
        c.sub_reserved_bytes(120);
        c.add_reserved_bytes(60);
        // Peak is the most held at once (150), not the sum of grows (210) and
        // not the final level (90).
        assert_eq!(c.peak_reserved_bytes(), 150);
        c.sub_reserved_bytes(1_000);
        c.add_reserved_bytes(10);
        assert_eq!(
            c.peak_reserved_bytes(),
            150,
            "an over-shrink must clamp at zero rather than wrap"
        );
        c.reset();
        assert_eq!(c.peak_reserved_bytes(), 0);
    }
}
