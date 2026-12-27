// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Public `Session::fork(name)` API.
//!
//! The builder runs the open-or-create flow against the fork
//! registry, drives the create 2PC against Lance branches, constructs
//! a [`uni_store::fork::ForkScope`], and returns a forked [`Session`]
//! whose reads route through the fork's branches via `base_paths`
//! and whose writes (Phase 2 onwards) land on the fork's branches.

// Rust guideline compliant

use std::collections::BTreeMap;
use std::future::IntoFuture;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tracing::{debug, instrument};
use uni_common::api::error::{Result, UniError};
use uni_common::core::fork::{ForkId, ForkInfo, ForkStatus};
use uni_store::fork::{ForkRegistryHandle, ForkScope};

use super::session::Session;

/// Builder returned by [`Session::fork`].
///
/// Drive it with `.await` for the open-or-create flow, or `.new_().await`
/// to require fresh creation. Errors with [`UniError::ForkAlreadyExists`]
/// when `.new_()` is set and the fork already exists.
pub struct ForkBuilder<'a> {
    parent: &'a Session,
    name: String,
    must_create: bool,
    ttl: Option<Duration>,
}

impl<'a> ForkBuilder<'a> {
    pub(crate) fn new(parent: &'a Session, name: String) -> Self {
        Self {
            parent,
            name,
            must_create: false,
            ttl: None,
        }
    }

    /// Require that the fork is newly created.
    ///
    /// `session.fork("x").new_().await` errors with `ForkAlreadyExists`
    /// if a fork named `x` is already in the registry.
    #[must_use]
    pub fn new_(mut self) -> Self {
        self.must_create = true;
        self
    }

    /// Phase 4a: set a wall-clock TTL on the fork. The background
    /// sweeper drops the fork (cascade) once `Utc::now()` passes
    /// `created_at + ttl` (never, when that is past the year 9999). Override of `UniConfig::fork_default_ttl`
    /// for this fork only.
    ///
    /// Has no effect when the fork already exists (open-or-create
    /// returns the existing entry, whose TTL was set at create time).
    #[must_use]
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = Some(ttl);
        self
    }

    /// Drive the open-or-create flow. Used by [`IntoFuture`] but kept
    /// `pub(crate)` for an explicit call site if ever needed.
    #[instrument(skip(self), fields(fork_name = %self.name, must_create = self.must_create))]
    pub(crate) async fn build(self) -> Result<Session> {
        // Validate the name before touching the registry / name-lock — it
        // becomes a registry key and is written into the on-disk catalog
        // (L5). Reject empty/whitespace/over-long/control-char names.
        validate_fork_name(&self.name)?;

        let parent = self.parent;
        let registry = parent.db.fork_registry.clone();

        // Acquire per-name lock for the entire open-or-create flow.
        // This prevents two concurrent callers from both running create
        // 2PC against the same name.
        let name_lock = registry.name_lock(&self.name).await;
        let _name_guard = name_lock.lock().await;

        // Open-or-create dispatch.
        let mut vertices_at_fork_point = None;
        let info = match registry.get(&self.name).await {
            Ok(existing) => {
                if self.must_create {
                    return Err(UniError::ForkAlreadyExists { name: self.name });
                }
                match existing.status {
                    ForkStatus::Active => existing,
                    ForkStatus::Pending => {
                        return Err(UniError::ForkLifecycle {
                            name: self.name.clone(),
                            stage: "pending_open",
                            source: "fork is mid-creation; try again after recovery".into(),
                        });
                    }
                    ForkStatus::Tombstoned => {
                        return Err(UniError::ForkLifecycle {
                            name: self.name.clone(),
                            stage: "tombstoned_open",
                            source: "fork is being dropped; choose a different name".into(),
                        });
                    }
                    // ForkStatus is `#[non_exhaustive]`; future variants
                    // surface as a clear lifecycle error rather than
                    // silently opening.
                    other => {
                        return Err(UniError::ForkLifecycle {
                            name: self.name.clone(),
                            stage: "unknown_status",
                            source: format!("unknown fork status {other:?}").into(),
                        });
                    }
                }
            }
            Err(UniError::ForkNotFound { .. }) if parent.db.is_read_only() => {
                // Creating a fork writes the store (the registry, branches, an
                // allocator), which a read-only handle never does: the
                // writer holds the store, and a registry write from here
                // would make it fence itself.
                return Err(UniError::ReadOnly {
                    operation: format!("create fork '{}' from a read-only handle", self.name),
                });
            }
            Err(UniError::ForkNotFound { .. }) => {
                // Creating a fork branches every table and writes the
                // catalog: an act on the database as a whole, as a snapshot
                // is. Opening one needs nothing beyond what is run on it.
                parent.authorize_action(
                    uni_query::authz::AuthzVerb::Dbms,
                    "<create-fork>",
                    &Default::default(),
                )?;
                // Resolve effective TTL: builder override > config default > None.
                let effective_ttl = self.ttl.or(parent.db.config.fork_default_ttl);
                let (info, vertices) =
                    create_fork_2pc(parent, &registry, self.name.clone(), effective_ttl).await?;
                vertices_at_fork_point = vertices;
                info
            }
            Err(other) => return Err(other),
        };

        // Build the scope (per-session — its ForkHolderGuard increments
        // the registry's holder count, which `drop_fork` consults).
        let overlay = registry.load_schema_overlay(&info.id).await?;
        let scope = Arc::new(ForkScope::new(
            Arc::new(info.clone()),
            overlay,
            registry.clone(),
        ));

        // Phase 2 Day 8: same-fork sessions share an `Arc<UniInner>`
        // so commits from one session are immediately visible to
        // sibling sessions (they share the same Writer + L0). The
        // per-name `name_lock` held above serializes concurrent
        // `fork(name)` calls on the same name, so the check-then-insert
        // below is race-free.
        let forked_inner_arc = match parent
            .db
            .fork_inners
            .get(&info.id)
            .and_then(|w| w.upgrade())
        {
            Some(existing) => {
                debug!(fork_id = %info.id, fork_name = %info.name, "fork inner cache hit");
                existing
            }
            None => {
                let opened = parent
                    .db
                    .at_fork(scope.clone(), vertices_at_fork_point)
                    .await;
                let (new_inner, recovered_loads, recovered_commits) = match opened {
                    Ok(opened) => opened,
                    Err(e) => {
                        let storage = &parent.db.storage;
                        return Err(super::fork_check::explain_failed_open(&info, storage, e).await);
                    }
                };
                let new_inner = Arc::new(new_inner);
                parent
                    .db
                    .fork_inners
                    .insert(info.id, Arc::downgrade(&new_inner));
                // Commits the fork's WAL recovered unannounced are announced
                // now, and bulk loads on this fork that its recovery completed
                // emit their events, as an ordinary fork load does.
                super::wal_recovery::deliver_recovered_commits(&new_inner, recovered_commits);
                super::bulk_events::deliver_recovered_loads(&new_inner, recovered_loads).await;
                debug!(fork_id = %info.id, fork_name = %info.name, "fork inner cache miss; constructed");
                new_inner
            }
        };

        // The forked session's cancellation is linked to the parent's, so a
        // parent cancel cascades to the child, and it acts for the parent's
        // principal.
        Ok(Session::new_forked(forked_inner_arc, scope, parent))
    }
}

impl<'a> IntoFuture for ForkBuilder<'a> {
    type Output = Result<Session>;
    type IntoFuture = Pin<Box<dyn std::future::Future<Output = Self::Output> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.build())
    }
}

/// Maximum fork-name length. Generous; the cap is hygiene (the name is a
/// registry key and lands in the on-disk catalog), not a storage limit.
const MAX_FORK_NAME_LEN: usize = 255;

/// Validate a fork name before any registry/catalog state is created (L5).
///
/// Rejects empty/all-whitespace names, names over [`MAX_FORK_NAME_LEN`]
/// bytes, and names containing control characters (e.g. `\n`, `\0`).
fn validate_fork_name(name: &str) -> Result<()> {
    if name.is_empty() || name.chars().all(char::is_whitespace) {
        return Err(UniError::ForkNameInvalid {
            reason: "name must be non-empty and not all whitespace".to_string(),
        });
    }
    if name.len() > MAX_FORK_NAME_LEN {
        return Err(UniError::ForkNameInvalid {
            reason: format!("name exceeds {MAX_FORK_NAME_LEN} bytes"),
        });
    }
    if let Some(c) = name.chars().find(|c| c.is_control()) {
        return Err(UniError::ForkNameInvalid {
            reason: format!("name contains a control character ({c:?})"),
        });
    }
    Ok(())
}

/// Run the 4-step create 2PC and return the now-`Active` ForkInfo.
/// Capture a fork point from a parent that has no writer (a read-only handle).
///
/// The writer-backed path ([`uni_store::Writer::flush_and_capture_fork_point`])
/// flushes L0 and then reads three things under `flush_lock`: the allocator
/// HWM, the MVCC version HWM, and each dataset's Lance version. A read-only
/// parent has no L0 to flush, and all three are still available to it:
///
/// * the id allocator is lifted out of the writer before it is dropped on a
///   read-only open, for exactly this purpose (`UniInner::id_allocator`);
/// * so is the L0 tier, which carries the MVCC version HWM;
/// * dataset versions come from the branching backend, which needs no writer.
///
/// No `flush_lock` is taken because there is nothing to serialise against on
/// this handle — it cannot write. A *different* handle writing concurrently is
/// outside the single-writer model either way.
async fn capture_fork_point_without_writer(
    parent: &Session,
    candidate_datasets: &[String],
    parent_branches: &BTreeMap<String, String>,
) -> Result<uni_store::ForkPoint> {
    let mut fork_point = uni_store::ForkPoint::default();

    if let Some(allocator) = parent.db.id_allocator.as_ref() {
        let (vid_hwm, eid_hwm) = allocator.current_hwm().await;
        fork_point.vid_hwm = vid_hwm;
        fork_point.eid_hwm = eid_hwm;
    }

    if let Some(l0) = parent.db.l0_manager.as_ref() {
        fork_point.version_hwm = l0.get_current().read().current_version;
    }

    let backend = parent.db.storage.backend();
    if let Some(branching) = backend.branching() {
        for name in candidate_datasets {
            if parent
                .fork_scope()
                .is_some_and(|scope| scope.branch_for(name).is_none())
            {
                continue;
            }
            if !branching
                .table_exists(name)
                .await
                .map_err(UniError::Internal)?
            {
                continue;
            }
            let version = branching
                .current_version(name)
                .await
                .map_err(UniError::Internal)?;
            fork_point.dataset_versions.insert(name.clone(), version);

            if let Some(parent_branch) = parent_branches.get(name) {
                let branch_version = branching
                    .current_version_on_branch(name, parent_branch)
                    .await
                    .map_err(UniError::Internal)?;
                fork_point
                    .parent_branch_versions
                    .insert(name.clone(), branch_version);
            }
        }
    }

    Ok(fork_point)
}

/// How long fork creation waits for a bulk load being published on the parent
/// to finish before giving up with a retryable error.
const FORK_BULK_PUBLISH_WAIT: Duration = Duration::from_secs(30);

/// [`FORK_BULK_PUBLISH_WAIT`], or the milliseconds the
/// `fork::create-bulk-publish-wait` test seam returns.
fn bulk_publish_wait() -> Duration {
    fail::fail_point!("fork::create-bulk-publish-wait", |ms| {
        Duration::from_millis(ms.and_then(|m| m.parse().ok()).unwrap_or(0))
    });
    FORK_BULK_PUBLISH_WAIT
}

/// When a fork created at `now` with `ttl` expires.
///
/// `None`, never, for an end past the year 9999: `now + ttl` panics once it
/// leaves chrono's range, and no reader of the date (RFC 3339, Python's
/// `datetime`) can hold a later year.
fn expiry(
    now: chrono::DateTime<chrono::Utc>,
    ttl: Duration,
) -> Option<chrono::DateTime<chrono::Utc>> {
    use chrono::Datelike;
    now.checked_add_signed(chrono::Duration::from_std(ttl).ok()?)
        .filter(|end| end.year() <= 9999)
}

async fn create_fork_2pc(
    parent: &Session,
    registry: &Arc<ForkRegistryHandle>,
    name: String,
    ttl: Option<Duration>,
) -> Result<(ForkInfo, Option<u64>)> {
    // L6 backstop: every schema label/edge-type name becomes part of the name of
    // a dataset and of a `fork_{id}_…` Lance branch.
    // `add_label`/`add_edge_type` already reject a name that cannot be used,
    // but the schemaless `get_or_assign_edge_type_id` interning path is
    // infallible and bypasses that — so re-validate here, before any flush,
    // registry entry, or branch is created. Fails fast with no residue.
    {
        use uni_common::core::schema::SchemaManager;
        let schema = parent.db.schema.schema();
        for label in schema.labels.keys() {
            SchemaManager::validate_schema_element_name("Label", label)?;
        }
        for edge_type in schema.edge_types.keys() {
            SchemaManager::validate_schema_element_name("Edge type", edge_type)?;
        }
        // Schemaless edge types name `deltas_…` datasets and branches too,
        // provisional ones included: a running transaction may commit them.
        for edge_type in schema.schemaless_registry.all_names() {
            SchemaManager::validate_schema_element_name("Edge type", edge_type)?;
        }
    }

    // Materialize the fork point. A fork branches off concrete Lance
    // dataset versions and resolves reads through `base_paths`; it never
    // consults the parent's in-memory L0 buffer. Any writes the parent
    // committed but has not flushed (L0) are therefore invisible to the
    // child unless we flush them to L1 (Lance) first. `flush_to_l1(None)`
    // is idempotent and a no-op when L0 is empty, so it is safe and cheap
    // for both primary and nested parents. It runs before we capture
    // `parent_snapshot_id` and the allocator HWM below, so branches are
    // created from the post-flush version.
    //
    // Snapshot isolation is unaffected: this only materializes writes the
    // parent had *already committed* at fork time. Writes committed after
    // the fork are not flushed here and stay invisible to the fork (see
    // `fork_read_only::fork_sees_fork_point_state_after_primary_writes`).
    //
    // Fixes #97: before this, a primary-parent fork (and especially an
    // in-memory DB, which never auto-flushes) branched off a stale/empty
    // Lance tip and read zero rows for data the parent read correctly.
    // The flush used to be gated on `parent.is_forked()`, leaving the
    // primary case to a `db.flush()`-before-fork convention that uni-db
    // neither requires nor recommends.
    // Materialize *and* atomically capture the fork point (M1). A single
    // `flush_and_capture_fork_point` call flushes the parent's
    // committed-but-unflushed L0 and, under the same held `flush_lock`,
    // reads the allocator HWM and every existing dataset's Lance version.
    // Capturing under the lock closes the window in which a concurrent
    // parent commit/flush could advance the allocator or a dataset tip
    // between the flush and the reads — otherwise the fork could branch
    // off post-fork-point rows or bootstrap a stale HWM and collide VIDs.
    // The captured per-dataset versions are passed into
    // `build_datasets_for_fork` so branches are cut at the fork-point
    // version rather than a re-read live tip.
    // Asked for before the catalog is read, and compared once the Pending entry
    // below is persisted: a restore in between may bring back a dataset the
    // list lacks. `Writer::restore_epoch` covers one that has not begun to
    // replace the state by then.
    let state = parent.db.storage.store_states().settled().await?;
    let restore_epoch = parent.db.writer.as_ref().map(|w| w.restore_epoch());
    let candidate_datasets = fork_candidate_dataset_names(&parent.db.schema.schema());
    // For a nested fork, resolve the parent's branch name per dataset so the
    // writer can capture each parent-branch tip under `flush_lock` (the child
    // branches off that tip, which advances independently of `main`). Empty when
    // the parent is the primary DB (`fork_scope()` is `None`).
    let parent_branches: BTreeMap<String, String> = match parent.fork_scope() {
        Some(scope) => candidate_datasets
            .iter()
            .filter_map(|name| scope.branch_for(name).map(|b| (name.clone(), b)))
            .collect(),
        None => BTreeMap::new(),
    };
    // From before the versions to branch from are read until the branches keep
    // them: a version cleanup in between could delete them.
    let hold = parent.db.storage.backend().hold_cleanup();
    // A bulk load publishes table by table, hidden from the parent's readers
    // by its bulk visibility gate until the last table lands. A fork point
    // captured part way through would cut the branches with only some of the
    // load's tables and keep that partial load for good (the fork reads with
    // a gate of its own, which knows nothing of the parent's publish). So the
    // capture waits for the parent's gate to open, and is retried when the
    // gate's epoch moved during it -- a publish began meanwhile.
    let gate = Arc::clone(parent.db.storage.bulk_gate());
    let deadline = tokio::time::Instant::now() + bulk_publish_wait();
    let fork_point = loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let Some(epoch) = gate.wait_open(remaining).await else {
            return Err(UniError::ForkLifecycle {
                name,
                stage: "bulk_publish",
                source: "a bulk load is still being published on the parent, and a fork \
                         point taken now would keep only part of it; nothing was created, \
                         retry the fork"
                    .into(),
            });
        };
        // Test seam: the gate was open; a publish may begin before the capture.
        fail::fail_point!("fork::create-before-capture");
        let captured = if let Some(writer_lock) = &parent.db.writer {
            let writer: &uni_store::Writer = writer_lock.as_ref();
            writer
                .flush_and_capture_fork_point(&candidate_datasets, &parent_branches)
                .await
                .map_err(UniError::Internal)?
        } else {
            // A read-only parent has no writer, but a fork point is still fully
            // determined: there is no L0 to flush, and every high-water mark the
            // fork needs is readable from state the handle already holds.
            //
            // Defaulting here instead — which is what this branch used to do —
            // handed the fork `version_hwm = vid_hwm = eid_hwm = 0` against a
            // perfectly non-empty parent. The fork's MVCC floor then started at 0
            // (its first commit reported version 1 rather than parent-HWM + 1) and
            // its allocator bootstrapped from VID 0, colliding with the parent's
            // pre-existing rows so that Lance's read-merge shadowed the fork's own
            // writes. Issue #169.
            capture_fork_point_without_writer(parent, &candidate_datasets, &parent_branches).await?
        };
        if gate.epoch() == epoch {
            break captured;
        }
        debug!(fork = %name, "a bulk publish began during the fork-point capture; retrying it");
    };

    // Capture parent state at fork-point: snapshot id and schema version.
    let snapshot_manager = parent.db.storage.snapshot_manager();
    let parent_snapshot_id = snapshot_manager
        .load_latest_snapshot()
        .await
        .map_err(UniError::Internal)?
        .map(|m| m.snapshot_id)
        .unwrap_or_else(|| "uninitialized".to_string());
    let schema_version = parent.db.schema.schema().schema_version;

    let fork_id = ForkId::new();
    let mut info = ForkInfo::new_pending(
        fork_id,
        name.clone(),
        parent_snapshot_id.clone(),
        schema_version,
    );
    // Bootstrap the fork's MVCC version floor to the parent's fork-point
    // version HWM so a fork transaction's `_version <= pin` read still sees
    // inherited (base_paths) rows. Without this the fork starts at version
    // 0 and in-tx reads filter out every inherited row.
    info.fork_point_version_hwm = fork_point.version_hwm;
    // The id floors the fork's own allocator starts at: ids below them on
    // the fork were inherited, which is what lets the diff pair an edited
    // row with its ancestor's by id.
    info.fork_point_vid_hwm = fork_point.vid_hwm;
    info.fork_point_eid_hwm = fork_point.eid_hwm;
    // Phase 3: record the parent fork id when this is a nested fork.
    // `parent_fork_id == None` ⇒ parent is primary.
    info.parent_fork_id = parent.fork_scope().map(|s| s.fork_id());
    // Phase 4a: stamp TTL expiry at create time. The sweeper reads
    // `ttl_expires_at` and drops once `Utc::now()` is past it.
    info.ttl_expires_at = ttl.and_then(|ttl| expiry(chrono::Utc::now(), ttl));

    // Crash/race seam: the fork point is captured but the fork is not yet
    // registered, so a restore running now cannot see it.
    fail::fail_point!("fork::create-before-begin");

    // Step 2: persist the Pending entry.
    registry.begin_create(info).await?;
    // A restore that started after the capture rewound primary under the
    // fork point just taken, and could not see this fork to refuse. Any
    // restore starting from here on sees the Pending entry and refuses. The
    // rename or drop of a property counts as one.
    if let Some(writer) = parent.db.writer.as_ref()
        && (restore_epoch != Some(writer.restore_epoch()) || state.check().is_err())
    {
        if let Err(rb) = registry.rollback_create(&name).await {
            tracing::warn!("rollback after a racing snapshot restore failed: {rb}");
        }
        return Err(UniError::ForkLifecycle {
            name,
            stage: "restore_race",
            source: "a snapshot restore, or a rename or drop of a property, ran while the \
                     fork was being created, so its fork point predates the state served now; \
                     retry the fork"
                .into(),
        });
    }
    // Crash seam: a Pending entry exists with no allocator and no branches.
    // Recovery must roll it back — it never rolls a Pending fork forward,
    // because doing so would require verifying every branch exists.
    fail::fail_point!("fork::create-after-begin");

    // Phase 2 Day 7: bootstrap the fork's IdAllocator above primary's
    // current HWM. Without this, the fork starts at VID 0 and collides
    // with primary's pre-existing rows visible through the `base_paths`
    // chain — Lance read-merge then shadows the fork's writes. See
    // module rustdoc on `uni_store::fork::id_alloc` for the full
    // discussion. The HWM was captured atomically with the flush above
    // (under `flush_lock`), so it cannot have drifted from the dataset
    // versions the branches are cut at.
    if let Err(e) = uni_store::fork::id_alloc::bootstrap_fork_from_primary_hwm(
        parent.db.storage.store(),
        &fork_id,
        fork_point.vid_hwm,
        fork_point.eid_hwm,
    )
    .await
    {
        if let Err(rb) = registry.rollback_create(&name).await {
            tracing::warn!("rollback after id-allocator bootstrap failed: {rb}");
        }
        return Err(UniError::Internal(e));
    }
    // Crash seam: Pending entry plus an id-allocator file, still no branches.
    // Note the allocator file is what `rollback_create` does *not* remove, so
    // this seam is also how the orphaned-allocator question gets asked.
    fail::fail_point!("fork::create-after-allocator");

    // Step 3: create one Lance branch per known dataset. Phase 1
    // collects the dataset list from the *current* schema's labels +
    // edge types. New labels created on a forked session land in
    // Phase 2 (on-the-fly dataset+branch creation).
    let datasets = match build_datasets_for_fork(
        parent,
        fork_id,
        &fork_point.dataset_versions,
        &fork_point.parent_branch_versions,
    )
    .await
    {
        Ok(ds) => ds,
        Err(e) => {
            // Recovery on next boot will roll back the Pending entry
            // and force-delete any partial branches. We also try a
            // best-effort rollback here so the state is clean if the
            // process keeps running.
            if let Err(rb) = registry.rollback_create(&name).await {
                tracing::warn!("rollback after partial create_branch failed: {rb}");
            }
            return Err(e);
        }
    };

    drop(hold);

    // Step 4: promote to Active with the full datasets map.
    match registry.finish_create(&name, datasets.clone()).await {
        Ok(active) => {
            let vertices = uni_store::backend::table_names::main_vertex_table_name();
            let versions = match parent.fork_scope() {
                Some(_) => &fork_point.parent_branch_versions,
                None => &fork_point.dataset_versions,
            };
            Ok((active, versions.get(vertices).copied()))
        }
        Err(e) => {
            // The entry goes first. The write that failed may have landed, so
            // until it is known to be gone the stored fork may be Active, and
            // must keep its branches.
            match registry.rollback_create(&name).await {
                Ok(()) => delete_branches(parent, &datasets).await,
                Err(rb) => tracing::warn!("rollback after a failed registration failed: {rb}"),
            }
            Err(e)
        }
    }
}

/// Record every schemaless edge type `schema` has interned in the fork's
/// persisted overlay.
///
/// A fork's merged schema is never saved (it shares primary's catalog path),
/// so this is what lets a reopened fork resolve the `deltas_{type}_*` data
/// of a schemaless edge type first written on the fork. Called after each
/// fork commit and after the fork's WAL replay at open. A no-op when nothing
/// is new.
///
/// # Errors
/// Returns the overlay PUT failure.
pub(crate) async fn record_fork_schemaless_edge_types(
    scope: &uni_store::fork::ForkScope,
    schema: &uni_common::core::schema::SchemaManager,
) -> anyhow::Result<()> {
    scope
        .record_schemaless_edge_types(schema.schemaless_edge_type_names())
        .await
        .map(|_| ())
}

/// Candidate Lance dataset names a fork may branch, derived from `schema`.
///
/// The single source of truth for fork dataset naming, shared by the
/// fork-point version capture ([`uni_store::Writer::flush_and_capture_fork_point`])
/// and [`build_datasets_for_fork`] so the captured versions key exactly
/// the datasets the fork later branches. Includes the main `vertices` /
/// `edges` tables, per-label `vertices_{label}`, and per-edge-type
/// `deltas_{type}_{dir}` / `adjacency_{type}_{dir}` tables. Membership is
/// schema-derived; on-disk existence is checked by the consumer.
pub(crate) fn fork_candidate_dataset_names(
    schema: &uni_common::core::schema::Schema,
) -> Vec<String> {
    use uni_store::backend::table_names;

    let mut names: Vec<String> = Vec::new();

    // Main label-agnostic tables. `flush_to_l1` always writes here.
    names.push("vertices".to_string());
    names.push("edges".to_string());

    // Per-label vertex tables.
    for label in schema.labels.keys() {
        names.push(table_names::vertex_table_name(label));
    }

    // Per-edge-type delta + adjacency tables, for declared and schemaless
    // edge types alike: a schemaless type flushes to `deltas_{type}_*` just
    // as a declared one does. Leaving it out left its tables unbranched, so
    // the fork read primary's live table and saw primary's post-fork edges.
    // Provisional names included: a transaction running on the parent may
    // commit edges of one after the fork point, and an unbranched table would
    // show them to the fork.
    let schemaless = schema
        .schemaless_registry
        .all_names()
        .filter(|name| schema.resolve_edge_type(name).is_none());
    for edge_type in schema
        .edge_types
        .keys()
        .map(String::as_str)
        .chain(schemaless)
    {
        for direction in ["fwd", "bwd"] {
            names.push(table_names::delta_table_name(edge_type, direction));
            names.push(table_names::adjacency_table_name(edge_type, direction));
        }
    }

    names
}

/// Deletes the branches of a fork that was not created.
///
/// One that cannot be deleted is left behind and logged: no fork names it.
async fn delete_branches(parent: &Session, datasets: &BTreeMap<String, String>) {
    let Some(branching) = parent.db.storage.backend().branching() else {
        return;
    };
    for (dataset, branch) in datasets {
        if let Err(e) = branching.delete_branch(dataset, branch).await {
            tracing::warn!(
                %dataset,
                %branch,
                "deleting a branch after a failed fork creation failed: {e}"
            );
        }
    }
}

/// Walk the schema's labels and edge types, calling
/// [`uni_store::backend::ForkBranching::create_branch`] for each existing
/// dataset. Returns the dataset → branch map.
///
/// Branches every dataset that exists on disk at fork-point, including:
/// - the main `vertices` and `edges` tables (label-agnostic; written by
///   `flush_to_l1`),
/// - per-label `vertices_{label}` tables,
/// - per-edge-type `deltas_{type}_{fwd,bwd}` tables,
/// - per-edge-type `adjacency_{type}_{fwd,bwd}` tables (if compaction
///   has produced them).
///
/// Datasets that don't exist on disk yet (e.g. a label declared in
/// schema but never written, or compaction-only adjacency tables on a
/// fresh DB) are skipped here. They get branched on-the-fly inside
/// [`crate::api::fork::ensure_branch_for`] the first time the fork's
/// writer touches them.
async fn build_datasets_for_fork(
    parent: &Session,
    fork_id: ForkId,
    captured_versions: &BTreeMap<String, u64>,
    parent_branch_versions: &BTreeMap<String, u64>,
) -> Result<BTreeMap<String, String>> {
    let schema = parent.db.schema.schema();
    let branching =
        parent
            .db
            .storage
            .backend()
            .branching()
            .ok_or_else(|| UniError::ForkLifecycle {
                name: format!("<fork:{fork_id}>"),
                stage: "branching",
                source: anyhow::anyhow!(
                    "storage backend does not support fork branching; forks require a \
                 backend implementing ForkBranching"
                )
                .into(),
            })?;

    let mut branches: BTreeMap<String, String> = BTreeMap::new();
    let candidate_names = fork_candidate_dataset_names(&schema);

    // Phase 3: when the parent is a forked session, route every Lance
    // `create_branch` call through the parent's branch so the child's
    // `base_paths` chain is `child_branch → parent_branch → main`.
    // When the parent is primary, the parent branch is implicitly main
    // and the legacy `current_version` / `create_branch` helpers apply.
    let parent_scope = parent.fork_scope();

    // L3: every branch we *attempt* to create, recorded before the call so a
    // partially-created branch on a mid-loop failure can be force-deleted —
    // otherwise it would orphan as a "zombie" (no registry entry references
    // it, so neither in-process rollback nor recovery would reclaim it).
    let mut attempted: Vec<(String, String)> = Vec::new();
    let build_result: Result<()> = async {
        for dataset_name in candidate_names {
            // Only datasets present in the captured snapshot may be inherited.
            // A table materialized on primary after capture is still absent.
            if !captured_versions.contains_key(&dataset_name) {
                continue;
            }

            let branch_name = uni_store::fork::branch_name(&fork_id, &dataset_name);
            attempted.push((dataset_name.clone(), branch_name.clone()));
            match parent_scope
                .as_ref()
                .and_then(|s| s.branch_for(&dataset_name))
            {
                Some(parent_branch) => {
                    // Nested fork: branch off the parent fork's branch tip, at
                    // the version captured under `flush_lock` (D2) — NOT a re-read
                    // of the live tip, which a concurrent parent commit+flush
                    // could have advanced past the fork point. Mirrors the
                    // primary arm below (captured value + should-never-fire live
                    // fallback for a dataset that materialized after capture).
                    fail::fail_point!("nested_fork_before_branch");
                    let parent_v = match parent_branch_versions.get(&dataset_name) {
                        Some(v) => *v,
                        None => branching
                            .current_version_on_branch(&dataset_name, &parent_branch)
                            .await
                            .map_err(|e| UniError::ForkLifecycle {
                                name: format!("<fork:{fork_id}>"),
                                stage: "current_version_on_branch",
                                source: e.into(),
                            })?,
                    };
                    branching
                        .create_branch_from(&dataset_name, &branch_name, &parent_branch, parent_v)
                        .await
                        .map_err(|e| UniError::ForkLifecycle {
                            name: format!("<fork:{fork_id}>"),
                            stage: "create_branch_from",
                            source: e.into(),
                        })?;
                }
                None => {
                    // Either parent is primary (no scope), or parent is a
                    // fork that has no branch for this dataset yet. In both
                    // cases the legacy "branch off main" path is correct:
                    // - primary case: we want main as the child's ancestor.
                    // - nested-but-unbranched case: we'd otherwise need to
                    //   branch off "main with no parent fork branch", which
                    //   means the parent fork never wrote this dataset, so
                    //   main *is* the correct ancestor for the child as
                    //   well. (The child can write through on-the-fly
                    //   creation later; the registry record we build here
                    //   reflects only the primary-known dataset.)
                    if parent_scope.is_some() {
                        // No parent branch for this dataset — defer to
                        // on-the-fly creation when the child first writes,
                        // exactly like a primary-parent fork would for a
                        // brand-new label. Skip eager branching here.
                        continue;
                    }
                    // Primary-parent fork (M1): branch at the version captured
                    // atomically with the flush, not a re-read of the live
                    // tip. The captured map is built from the same candidate
                    // list + existence check, so the fallback (a dataset that
                    // somehow materialized after capture) should never fire,
                    // but keep it for robustness.
                    let parent_v = match captured_versions.get(&dataset_name) {
                        Some(v) => *v,
                        None => branching
                            .current_version(&dataset_name)
                            .await
                            .map_err(|e| UniError::ForkLifecycle {
                                name: format!("<fork:{fork_id}>"),
                                stage: "current_version",
                                source: e.into(),
                            })?,
                    };
                    branching
                        .create_branch(&dataset_name, &branch_name, parent_v)
                        .await
                        .map_err(|e| UniError::ForkLifecycle {
                            name: format!("<fork:{fork_id}>"),
                            stage: "create_branch",
                            source: e.into(),
                        })?;
                }
            }
            branches.insert(dataset_name, branch_name);
        }
        Ok(())
    }
    .await;

    if let Err(e) = build_result {
        // Force-delete every branch we attempted (idempotent: a never-created
        // branch is a no-op). This keeps a failed fork-create from leaking
        // zombie branches while the process keeps running; recovery provides
        // the same guarantee across a crash (see `recovery::rollback_branches`).
        for (dataset_name, branch_name) in &attempted {
            if let Err(rb) = branching.delete_branch(dataset_name, branch_name).await {
                tracing::warn!(
                    "fork-create cleanup: delete_branch '{branch_name}' on '{dataset_name}' failed: {rb}"
                );
            }
        }
        return Err(e);
    }

    Ok(branches)
}
