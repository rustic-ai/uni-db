// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Crash recovery for the fork registry.
//!
//! Invoked from `Uni::open` after schema load and before any session
//! handle is exposed. Walks the registry and tombstones to resume any
//! create that crashed in `Pending` or any drop that crashed
//! in/after the tombstone PUT.
//!
//! Phase 1 covers the synthetic-state path; Day 9 adds env-var-gated
//! fault injection in `lance_branch::create_branch` for end-to-end
//! crash tests.

// Rust guideline compliant

use std::collections::BTreeSet;
use std::sync::Arc;

use futures::StreamExt;
use object_store::ObjectStore;
use tracing::{info, instrument, warn};
use uni_common::api::error::UniError;
use uni_common::core::fork::{ForkId, ForkInfo, ForkStatus};

use super::registry::ForkRegistryHandle;
use crate::backend::branching::ForkBranching;

/// How many tables [`pin_fork_points`] works on at a time.
const PIN_CONCURRENCY: usize = 16;

/// What [`pin_fork_points`] found and did, as `{table}/{branch}`.
#[derive(Debug, Default)]
pub struct PinReport {
    /// Branches that got a pin.
    pub pinned: Vec<String>,
    /// Branches whose fork point is gone, so that nothing can keep it.
    pub lost: Vec<String>,
    /// Pins removed, as neither their fork nor their branch exists.
    pub removed: Vec<String>,
    /// Branches of no fork in the registry. They were kept, and pinned.
    pub unknown: Vec<String>,
    /// Tables that could not be done, with the reason.
    pub failed: Vec<(String, anyhow::Error)>,
}

/// Pin the fork points of the forks that earlier releases made.
///
/// A fork made now is pinned as it is made (see
/// [`lance_branch`](crate::backend::lance_branch)), and the registry says so
/// from the first fork on. Where it does not, this goes over `tables`, every
/// table on disk, and then sets that mark. Run it before anything can clean up
/// old versions.
///
/// It may stop anywhere and be repeated. A failure is logged and leaves the
/// mark unset, so the next writable open tries again; until then version cleanup
/// skips a table with a branch it might damage. A branch no fork names stays, as
/// the registry may have been lost.
#[instrument(skip_all, level = "info")]
pub async fn pin_fork_points(
    registry: &ForkRegistryHandle,
    tables: &[String],
    branching: &dyn ForkBranching,
) -> PinReport {
    let mut report = PinReport::default();
    let snapshot = registry.snapshot().await;
    if snapshot.fork_points_pinned {
        return report;
    }
    let forks: BTreeSet<ForkId> = snapshot.forks.values().map(|fork| fork.id).collect();
    let forks = &forks;
    let each: Vec<_> = tables
        .iter()
        .cloned()
        .map(|table| async move {
            let result = branching.pin_fork_points(&table, forks).await;
            (table, result)
        })
        .collect();
    let mut done = futures::stream::iter(each).buffer_unordered(PIN_CONCURRENCY);
    while let Some((table, result)) = done.next().await {
        match result {
            Ok(pins) => {
                let table = table.as_str();
                let named = |names: Vec<String>| {
                    names.into_iter().map(move |name| format!("{table}/{name}"))
                };
                report.pinned.extend(named(pins.pinned));
                report.lost.extend(named(pins.lost));
                report.removed.extend(named(pins.removed));
                report.unknown.extend(named(pins.unknown));
            }
            Err(e) => report.failed.push((table, e)),
        }
    }
    drop(done);

    if !report.lost.is_empty() {
        warn!(
            branches = ?report.lost,
            "these forks start from a version that is gone; what they read of it may be lost"
        );
    }
    if !report.unknown.is_empty() {
        warn!(
            branches = ?report.unknown,
            "these branches belong to no fork in the registry; they were kept, with the files \
             they read"
        );
    }
    for (table, e) in &report.failed {
        warn!(
            table = %table,
            "the forks of this table could not be protected against version cleanup; the next \
             open tries again: {e:#}"
        );
    }
    info!(
        tables = tables.len(),
        pinned = report.pinned.len(),
        removed = report.removed.len(),
        failed = report.failed.len(),
        "pinned what existing forks start from"
    );
    if report.failed.is_empty() {
        // Crash seam: every fork point is pinned, and nothing says so yet.
        fail::fail_point!("fork::pin-pass-before-mark");
        if let Err(e) = registry.record_fork_points_pinned().await {
            warn!("the pinned fork points could not be recorded; the next open looks again: {e}");
        }
    }
    report
}

/// Every branch that `info`'s fork may have, as table and branch: those on
/// record, and then one for each of `tables` that the record lacks.
///
/// A fork that writes to a table for the first time branches it and then records
/// the branch; a crash in between leaves a branch that only its name leads back
/// to. The fork's next write to that table clears it up. Whoever drops the fork
/// instead has to look for it, for nobody does later.
#[must_use]
pub fn branches_to_delete(info: &ForkInfo, tables: &[String]) -> Vec<(String, String)> {
    let recorded = info.datasets.clone().into_iter();
    let possible = tables
        .iter()
        .filter(|table| !info.datasets.contains_key(*table))
        .map(|table| (table.clone(), super::branch_name(&info.id, table)));
    recorded.chain(possible).collect()
}

/// Resume any partial create/drop left behind by a crash.
///
/// Returns the number of registry entries reconciled, useful for tests
/// and observability.
///
/// `branching` is `None` for a backend without copy-on-write branching. Such a
/// backend cannot have created any branches, so registry reconciliation still
/// runs in full and only the branch-deletion steps are skipped.
///
/// `candidate_datasets` are the tables an unfinished fork may have a branch of
/// that it did not record; see [`branches_to_delete`].
///
/// # Errors
///
/// Returns the underlying [`UniError`] from the first unrecoverable
/// failure. A missing branch is success. A branch that cannot be
/// deleted (typically one a tag pins) is not an error, but it keeps
/// its fork Tombstoned, tombstone and all, so the next open retries:
/// finishing the drop would orphan the branch.
#[instrument(
    skip(registry, storage_store, candidate_datasets, branching),
    level = "info"
)]
pub async fn recover_forks(
    registry: &ForkRegistryHandle,
    storage_store: &Arc<dyn ObjectStore>,
    candidate_datasets: &[String],
    branching: Option<&dyn ForkBranching>,
) -> Result<usize, UniError> {
    let mut reconciled = 0usize;

    // 1. Resume any `Pending` create — for Phase 1 we always roll back.
    //    Rolling forward (promote to Active) requires verifying that all
    //    expected branches were created, which the writer side may not
    //    have recorded yet at the point of crash. Conservative rollback
    //    is safe and simple.
    let snapshot = registry.snapshot().await;
    let pending: Vec<ForkInfo> = snapshot
        .forks
        .values()
        .filter(|f| f.status == ForkStatus::Pending)
        .cloned()
        .collect();

    for info in pending {
        info!(fork_name = %info.name, fork_id = %info.id, "rolling back Pending create");
        // Walk any partial branches and force-delete them.
        rollback_branches(&info, candidate_datasets, branching).await;
        registry.rollback_create(&info.name).await?;
        reconciled += 1;
    }

    // 2. Resume any `Tombstoned` registry entry — finish the drop.
    let snapshot = registry.snapshot().await;
    let tombstoned: Vec<ForkInfo> = snapshot
        .forks
        .values()
        .filter(|f| f.status == ForkStatus::Tombstoned)
        .cloned()
        .collect();

    for info in tombstoned {
        info!(fork_name = %info.name, fork_id = %info.id, "completing tombstoned drop");
        if !delete_all_branches(&info, candidate_datasets, branching).await {
            // `finish_drop` deletes the tombstone, the only anchor that brings
            // recovery back here: with a branch still on disk it would orphan
            // that branch (and any tag pinning it). Leave the fork Tombstoned
            // so the next open retries.
            warn!(
                fork_name = %info.name,
                fork_id = %info.id,
                "tombstoned drop left incomplete: a branch could not be deleted; \
                 the fork stays Tombstoned and the next open retries"
            );
            continue;
        }
        // Artifacts before `finish_drop`, matching `Uni::drop_fork`: the
        // tombstone is the anchor that brings us back here, so it must outlive
        // what it points at. The reverse order leaks the WAL directory and id
        // allocator if recovery itself is interrupted.
        super::delete_fork_artifacts(storage_store, &info.id).await;
        registry.finish_drop(&info).await?;
        reconciled += 1;
    }

    // 3. Sweep any orphan tombstones (schema mismatches, etc.). These
    //    have no registry entry but a tombstone file on disk — finish
    //    the drop and remove the file.
    let orphans = registry.list_tombstones().await?;
    for info in orphans {
        info!(
            fork_name = %info.name,
            fork_id = %info.id,
            "sweeping orphan tombstone"
        );
        if !delete_all_branches(&info, candidate_datasets, branching).await {
            // Keep the tombstone: it is the only record of these branches.
            warn!(
                fork_name = %info.name,
                fork_id = %info.id,
                "orphan tombstone kept: a branch could not be deleted; the next open retries"
            );
            continue;
        }
        // Artifacts before `finish_drop`, matching `Uni::drop_fork`: the
        // tombstone is the anchor that brings us back here, so it must outlive
        // what it points at. The reverse order leaks the WAL directory and id
        // allocator if recovery itself is interrupted.
        super::delete_fork_artifacts(storage_store, &info.id).await;
        registry.finish_drop(&info).await?;
        reconciled += 1;
    }

    Ok(reconciled)
}

/// Try to remove every branch in `info.datasets`, and each it may have of
/// `candidate_datasets`, returning whether all of them are gone.
///
/// Each failure is logged at warn level, with the tags pinning that branch
/// when there are any: Lance refuses to delete a tagged branch, even forced,
/// so a tag is the usual cause and the log says which one to remove. A
/// backend without branching has no branches, so that case is `true`.
async fn delete_all_branches(
    info: &ForkInfo,
    candidate_datasets: &[String],
    branching: Option<&dyn ForkBranching>,
) -> bool {
    let Some(branching) = branching else {
        return true;
    };
    let mut all_deleted = true;
    for (dataset, branch) in &branches_to_delete(info, candidate_datasets) {
        if let Err(e) = branching.delete_branch(dataset, branch).await {
            all_deleted = false;
            let blocking: Vec<String> = match branching.list_tags(dataset).await {
                Ok(tags) => tags
                    .into_iter()
                    .filter(|t| t.branch.as_deref() == Some(branch.as_str()))
                    .map(|t| t.name)
                    .collect(),
                Err(_) => Vec::new(),
            };
            warn!(
                fork_name = %info.name,
                dataset = %dataset,
                branch = %branch,
                blocking_tags = ?blocking,
                "delete_branch during recovery failed: {e}"
            );
        }
    }
    all_deleted
}

/// Removes what a create that crashed left of its branches.
///
/// The registry's `datasets` map is written last, so a Pending entry has none:
/// the names of its branches follow from the fork and from
/// `candidate_datasets`. A Pending fork was never Active, so it cannot have
/// been tagged; a failure is logged and the rollback proceeds. A branch left
/// behind that way has its pin and costs disk space only.
async fn rollback_branches(
    info: &ForkInfo,
    candidate_datasets: &[String],
    branching: Option<&dyn ForkBranching>,
) {
    delete_all_branches(info, candidate_datasets, branching).await;
}
