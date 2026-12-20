// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Fetch pushdown: one pass over the finished physical plan.
//!
//! A `LIMIT` (with or without `SKIP`) above an `ORDER BY` needs only the first
//! `skip + fetch` rows of the sort. Telling the `SortExec` so turns it into a
//! `TopK` that holds that many rows instead of sorting its whole input.
//!
//! This used to happen inside `plan_limit` while the limit was being planned,
//! which left three shapes out (#361, class K4):
//!
//! - `SKIP` returned early with a `GlobalLimitExec` and never pushed anything,
//!   so `ORDER BY k SKIP 64 LIMIT 65` sorted 4096 rows where 129 would do;
//! - `WITH … ORDER BY … LIMIT` went through a second copy of limit planning
//!   (`plan_internal_with_aliases`) that had no pushdown at all;
//! - `DISTINCT … ORDER BY … LIMIT` had its sort beneath an aggregate.
//!
//! Running once over the finished plan covers every way a limit can be
//! planned, and runs where the counts are known: a `$param` count deferred by
//! `prepare` is resolved by physical planning, before this pass.
//!
//! # What the pass may walk through
//!
//! From each `GlobalLimitExec { skip, fetch }` or `LocalLimitExec { fetch }`
//! it descends through operators that keep every row and the row order —
//! a projection, a deadline guard, read-set recording, batch coalescing —
//! and stops at the first other node. When that node is a `SortExec` it gets
//! `fetch = skip + fetch` (the smaller, if it already had one); when it is a
//! bare labelled scan reached through projections alone, the scan gets the
//! same fetch (#239). The limit itself stays on top: it still applies the
//! offset and the final cut.
//!
//! A total of zero is never pushed (a `TopK` with `k = 0` panics in
//! DataFusion, and the limit above already yields nothing), nor is a total
//! that overflows `usize`.
//!
//! # When a sort may become a `TopK`
//!
//! A `SortExec` with a fetch runs DataFusion's `TopK`, which cannot spill: it
//! keeps the rows that may still be among the first `k` in memory and fails
//! with resources exhausted when the pool refuses them. A full sort
//! (`ExternalSorter`) spills to disk instead. So under a bounded memory pool
//! the fetch is pushed into a sort only when `k` is at most the session's
//! `batch_size` ([`SortFetchBound`]); a larger `k` keeps the full, spillable
//! sort, which is how `ORDER BY … SKIP 90000 LIMIT 10` answered before #361's
//! pushdown and must still answer under a low `max_query_memory`.
//!
//! Why `batch_size`. DataFusion 54's `TopK` (`topk/mod.rs`) holds whole
//! input batches that contain at least one candidate row, and compacts them
//! into one batch of the `k` candidates only once they hold more than `2k`
//! rows; emitting interleaves one more copy of the `k` rows. Its footprint is
//! therefore about `3k` rows plus the batch being inserted. With
//! `k <= batch_size` that is at most four batches, the same order as what a
//! full sort holds before it can spill (a batch in memory plus its
//! `sort_spill_reservation_bytes` merge reservation, 10 MiB by default).
//! Beyond that the `TopK` grows with `k` while the full sort stays bounded,
//! and #213's measurements found the `TopK` gain to be a small-`k` effect (a
//! `k` of 400 000 ran at the same speed with and without the fetch), so the
//! bound gives up nothing measured. With an unbounded pool nothing can be
//! refused and every fetch is pushed, as before. A scan fetch (#239) is not
//! bounded: it makes the scan read fewer rows and holds nothing.

use std::sync::Arc;

use datafusion::error::Result as DFResult;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::sorts::sort::SortExec;

/// The largest fetch a `SortExec` may take, turning it into a `TopK`.
///
/// See the [module documentation](self) for why the bound is the session's
/// batch size under a bounded memory pool and absent under an unbounded one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SortFetchBound(Option<usize>);

impl SortFetchBound {
    /// No bound: every fetch is pushed into the sort.
    pub(crate) const UNBOUNDED: Self = Self(None);

    /// The bound for a query running under `limit` with `batch_size` rows
    /// per batch.
    pub(crate) fn for_pool(limit: &MemoryLimit, batch_size: usize) -> Self {
        match limit {
            MemoryLimit::Infinite => Self::UNBOUNDED,
            MemoryLimit::Finite(_) | MemoryLimit::Unknown => Self(Some(batch_size.max(1))),
        }
    }

    /// Whether a sort may take a fetch of `k` rows.
    fn admits(self, k: usize) -> bool {
        self.0.is_none_or(|max| k <= max)
    }
}

/// Pushes every limit's `skip + fetch` into the sort or scan beneath it.
///
/// A sort takes the fetch only when `bound` admits it (see the
/// [module documentation](self)). Advisory like the deadline guards: if a
/// rebuilt plan cannot be built or would change the output schema, the plan
/// is returned unchanged.
pub(crate) fn push_fetch_down(
    plan: Arc<dyn ExecutionPlan>,
    bound: SortFetchBound,
) -> Arc<dyn ExecutionPlan> {
    let original_schema = plan.schema();
    match rewrite(Arc::clone(&plan), bound) {
        Ok(rewritten) if rewritten.schema() == original_schema => rewritten,
        Ok(_) => {
            tracing::debug!("fetch pushdown skipped: rewriting changed the output schema");
            plan
        }
        Err(e) => {
            tracing::debug!(error = %e, "fetch pushdown skipped: plan cannot be rebuilt");
            plan
        }
    }
}

fn rewrite(
    plan: Arc<dyn ExecutionPlan>,
    bound: SortFetchBound,
) -> DFResult<Arc<dyn ExecutionPlan>> {
    let children = plan.children();
    if children.is_empty() {
        return Ok(plan);
    }
    let mut rebuilt = Vec::with_capacity(children.len());
    let mut changed = false;
    for child in children {
        let new_child = rewrite(Arc::clone(child), bound)?;
        changed |= !Arc::ptr_eq(&new_child, child);
        rebuilt.push(new_child);
    }

    if let Some(total) = limit_total(plan.as_ref())
        && let [child] = rebuilt.as_slice()
        && let Some(pushed) = push_into(Arc::clone(child), total, false, bound)?
    {
        rebuilt = vec![pushed];
        changed = true;
    }

    if changed {
        plan.with_new_children(rebuilt)
    } else {
        Ok(plan)
    }
}

/// `skip + fetch` of a limit node, when it is worth pushing.
fn limit_total(plan: &dyn ExecutionPlan) -> Option<usize> {
    let (skip, fetch) = match plan.downcast_ref::<GlobalLimitExec>() {
        Some(global) => (global.skip(), global.fetch()?),
        None => (0, plan.downcast_ref::<LocalLimitExec>()?.fetch()),
    };
    // `LocalLimitExec(usize::MAX)` is how the alias-propagating limit path
    // spells "no limit".
    if fetch == usize::MAX {
        return None;
    }
    skip.checked_add(fetch).filter(|&total| total > 0)
}

/// Pushes `total` into the first sort (or bare scan) under `plan`; `None`
/// when nothing beneath took it.
///
/// `through_other` is set once the walk has passed an operator a scan fetch
/// must not cross; only projections keep the scan reachable. A sort the
/// `bound` does not admit `total` for keeps its full (spillable) form, and the
/// walk stops there: the scan beneath must still produce every row.
fn push_into(
    plan: Arc<dyn ExecutionPlan>,
    total: usize,
    through_other: bool,
    bound: SortFetchBound,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        let fetch = sort.fetch().map_or(total, |f| f.min(total));
        if !bound.admits(fetch) {
            return Ok(None);
        }
        if sort.fetch() == Some(fetch) {
            return Ok(None);
        }
        return Ok(plan.with_fetch(Some(fetch)));
    }
    if !through_other
        && plan
            .downcast_ref::<crate::query::df_graph::scan::GraphScanExec>()
            .is_some()
    {
        if plan.fetch() == Some(total) {
            return Ok(None);
        }
        return Ok(plan.with_fetch(Some(total)));
    }
    let name = plan.name();
    let (transparent, keeps_scan_reachable) = match name {
        "ProjectionExec" => (true, true),
        // Pass-throughs that keep every row, in order.
        "DeadlineGuardExec" | "ReadSetRecordingExec" | "CoalesceBatchesExec" => (true, false),
        _ => (false, false),
    };
    if !transparent {
        return Ok(None);
    }
    let child = match plan.children().as_slice() {
        [child] => Arc::clone(child),
        _ => return Ok(None),
    };
    match push_into(child, total, through_other || !keeps_scan_reachable, bound)? {
        Some(pushed) => Ok(Some(plan.with_new_children(vec![pushed])?)),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unbounded_pool_admits_any_fetch() {
        let bound = SortFetchBound::for_pool(&MemoryLimit::Infinite, 8192);
        assert!(bound.admits(1));
        assert!(bound.admits(usize::MAX));
    }

    #[test]
    fn a_bounded_pool_admits_fetches_up_to_the_batch_size() {
        for limit in [MemoryLimit::Finite(1 << 20), MemoryLimit::Unknown] {
            let bound = SortFetchBound::for_pool(&limit, 8192);
            assert!(bound.admits(129));
            assert!(bound.admits(8192));
            assert!(!bound.admits(8193));
            assert!(!bound.admits(90_010));
        }
        // A zero batch size still admits a fetch of one row.
        assert!(SortFetchBound::for_pool(&MemoryLimit::Finite(1), 0).admits(1));
    }
}
