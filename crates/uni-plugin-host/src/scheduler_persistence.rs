// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Durable [`SchedulerPersistence`] backend for `uni-db`.
//!
//! Mirrors the
//! [`crate::persistence::SystemLabelPersistence`] pattern but scoped
//! to scheduler job state. Writes are dual-routed:
//!
//! 1. **JSON sidecar** at `<data_path>/_system/background_jobs.json`
//!    — atomic write-then-rename, source-of-truth at startup
//!    (`load_all`). The sidecar lives next to
//!    `declared_plugins.json` under the same `_system/` reservation.
//! 2. **`_BackgroundJob` graph label** (best-effort) — an internal record
//!    ([`SystemRecord`]) written through the shared
//!    [`crate::persistence::LazyCypherSink`] once `Uni::build` has wired it. Gives operators
//!    `MATCH (j:_BackgroundJob) RETURN j` visibility without needing
//!    a separate introspection procedure.

// Rust guideline compliant

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;

use serde::{Deserialize, Serialize};
use uni_common::Value;
use uni_plugin::host::SystemRecord;
use uni_plugin::qname::QName;
use uni_plugin::scheduler::{
    SchedulerJobRecord, SchedulerJobStatus, SchedulerPersistence, SchedulerPersistenceError,
};
use uni_plugin::traits::background::{CancellationToken, Schedule};

use crate::persistence::LazyCypherSink;
use uni_sidecar::VecSidecar;

/// JSON-encoded shape of a scheduler job row in the sidecar / system
/// label. Stable across restarts so the on-disk + on-graph forms are
/// the same.
///
/// `schedule` and `next_fire_at` are `#[serde(default)]` so sidecars
/// written by pre-M11-closure builds (which only carried
/// `qname`/`status`/`consecutive_failures`) keep deserializing. The
/// default for `schedule` is [`Schedule::Manual`], matching prior
/// behavior.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct PersistedJob {
    qname: String,
    status: String,
    consecutive_failures: u32,
    #[serde(default = "default_schedule")]
    schedule: Schedule,
    #[serde(default)]
    next_fire_at: Option<SystemTime>,
}

fn default_schedule() -> Schedule {
    Schedule::Manual
}

/// The status a row names; `Pending` for one this version does not know, so
/// that its job runs rather than being lost.
fn status_from_str(status: &str) -> SchedulerJobStatus {
    [
        SchedulerJobStatus::Running,
        SchedulerJobStatus::Idle,
        SchedulerJobStatus::FailedRetrying,
        SchedulerJobStatus::Cancelled,
    ]
    .into_iter()
    .find(|known| format!("{known:?}") == status)
    .unwrap_or(SchedulerJobStatus::Pending)
}

/// Durable [`SchedulerPersistence`] backed by a JSON sidecar.
///
/// The Cypher mirror is best-effort; failures are logged at debug.
#[derive(Debug)]
pub struct SystemLabelSchedulerPersistence {
    sidecar: VecSidecar<PersistedJob>,
    write_guard: parking_lot::Mutex<()>,
    cypher_sink: Arc<LazyCypherSink>,
}

impl SystemLabelSchedulerPersistence {
    /// Construct rooted at `data_path/_system/background_jobs.json`.
    #[must_use]
    pub fn new(data_path: impl Into<PathBuf>) -> Self {
        Self {
            sidecar: VecSidecar::new(data_path.into(), "background_jobs.json"),
            write_guard: parking_lot::Mutex::new(()),
            cypher_sink: Arc::new(LazyCypherSink::new()),
        }
    }

    /// Borrow the lazy Cypher sink so the host can wire it after
    /// `Uni::build` completes.
    #[must_use]
    pub fn cypher_sink(&self) -> &Arc<LazyCypherSink> {
        &self.cypher_sink
    }

    fn read_all(&self) -> Result<Vec<PersistedJob>, SchedulerPersistenceError> {
        self.sidecar
            .load()
            .map_err(|e| SchedulerPersistenceError::Backend(e.to_string()))
    }

    fn write_all(&self, rows: &[PersistedJob]) -> Result<(), SchedulerPersistenceError> {
        self.sidecar
            .store(rows)
            .map_err(|e| SchedulerPersistenceError::Backend(e.to_string()))
    }

    /// Serialize a read-modify-write against the sidecar: take the write
    /// guard, load the full row set, apply `f`, and persist the result
    /// atomically. Every mutating entry point routes through this so the
    /// lock → read → mutate → write skeleton lives in one place.
    fn mutate_rows<F>(&self, f: F) -> Result<(), SchedulerPersistenceError>
    where
        F: FnOnce(&mut Vec<PersistedJob>),
    {
        let _guard = self.write_guard.lock();
        let mut rows = self.read_all()?;
        f(&mut rows);
        self.write_all(&rows)
    }

    /// Writes the job's graph record: its status, or `None` once it is gone.
    fn publish(&self, qname: String, status: Option<String>) {
        self.cypher_sink.write_record(&SystemRecord {
            label: "_BackgroundJob",
            key: qname,
            properties: status.map(|s| HashMap::from([("status".to_owned(), Value::String(s))])),
        });
    }

    /// Changes the stored row of `id`, if there is one, and publishes its
    /// status.
    ///
    /// A run that starts or ends after its job was cancelled finds no row. It
    /// used to write one, and the next open brought the job back.
    fn update(
        &self,
        id: &QName,
        status: SchedulerJobStatus,
        change: impl FnOnce(&mut PersistedJob),
    ) -> Result<(), SchedulerPersistenceError> {
        let qname = id.to_string();
        let status = format!("{status:?}");
        let mut stored = false;
        self.mutate_rows(|rows| {
            if let Some(row) = rows.iter_mut().find(|r| r.qname == qname) {
                row.status.clone_from(&status);
                change(row);
                stored = true;
            }
        })?;
        if stored {
            self.publish(qname, Some(status));
        }
        Ok(())
    }
}

impl SchedulerPersistence for SystemLabelSchedulerPersistence {
    fn record_scheduled(
        &self,
        id: &QName,
        schedule: &Schedule,
    ) -> Result<(), SchedulerPersistenceError> {
        let qname_str = id.to_string();
        let next_fire_at = schedule.next_after(std::time::SystemTime::now());
        self.mutate_rows(
            |rows| match rows.iter_mut().find(|r| r.qname == qname_str) {
                Some(existing) => {
                    // Scheduled anew: an earlier run does not count for it.
                    existing.status = format!("{:?}", SchedulerJobStatus::Pending);
                    existing.consecutive_failures = 0;
                    existing.schedule = schedule.clone();
                    existing.next_fire_at = next_fire_at;
                }
                None => rows.push(PersistedJob {
                    qname: qname_str.clone(),
                    status: format!("{:?}", SchedulerJobStatus::Pending),
                    consecutive_failures: 0,
                    schedule: schedule.clone(),
                    next_fire_at,
                }),
            },
        )
    }

    fn record_started(
        &self,
        id: &QName,
        _started_at: std::time::SystemTime,
    ) -> Result<(), SchedulerPersistenceError> {
        self.update(id, SchedulerJobStatus::Running, |_| {})
    }

    fn record_finished(
        &self,
        id: &QName,
        finished_at: std::time::SystemTime,
        success: bool,
    ) -> Result<(), SchedulerPersistenceError> {
        let status = if success {
            SchedulerJobStatus::Idle
        } else {
            SchedulerJobStatus::FailedRetrying
        };
        // What `Scheduler::mark_finished` does to the job in memory.
        self.update(id, status, |row| {
            if success {
                row.consecutive_failures = 0;
            } else {
                row.consecutive_failures = row.consecutive_failures.saturating_add(1);
            }
            match row.schedule {
                Schedule::Periodic(_) | Schedule::Cron(_) => {
                    row.next_fire_at = row.schedule.next_after(finished_at);
                }
                _ if success => row.next_fire_at = None,
                _ => {}
            }
        })
    }

    fn cancel(&self, id: &QName) -> Result<(), SchedulerPersistenceError> {
        let qname_str = id.to_string();
        self.mutate_rows(|rows| rows.retain(|r| r.qname != qname_str))?;
        self.publish(qname_str, None);
        Ok(())
    }

    fn load_all(&self) -> Result<Vec<SchedulerJobRecord>, SchedulerPersistenceError> {
        let rows = self.read_all()?;
        let records: Vec<SchedulerJobRecord> = rows
            .into_iter()
            .filter_map(|r| {
                // The persisted `qname` is the dotted text of the name, which
                // does not say where the provider's id is split. The scheduler
                // and the provider lookup compare the text (`QName::same_name`),
                // so any split does. A name without a dot is never written by
                // this backend (every `QName` has two parts); such a row of a
                // hand-edited sidecar is dropped.
                let id = QName::parse(&r.qname).ok()?;
                Some(SchedulerJobRecord {
                    id,
                    // `Scheduler::restore_job` decides what is left to run.
                    status: status_from_str(&r.status),
                    next_fire_at: r.next_fire_at,
                    last_started_at: None,
                    last_finished_at: None,
                    consecutive_failures: r.consecutive_failures,
                    schedule: r.schedule,
                    cancel: CancellationToken::new(),
                })
            })
            .collect();
        Ok(records)
    }
}

/// Choose the appropriate [`SchedulerPersistence`] for a `Uni`
/// instance. Returns [`SystemLabelSchedulerPersistence`] for local-disk
/// paths and `None` (caller falls back to `MemoryPersistence`) for
/// remote / in-memory URIs.
#[must_use]
pub fn scheduler_persistence_for_data_path(
    data_path: Option<&std::path::Path>,
) -> (Arc<dyn SchedulerPersistence>, Option<Arc<LazyCypherSink>>) {
    match data_path {
        Some(path) => {
            let p = Arc::new(SystemLabelSchedulerPersistence::new(path.to_owned()));
            let sink = Arc::clone(p.cypher_sink());
            (p as Arc<dyn SchedulerPersistence>, Some(sink))
        }
        None => (Arc::new(uni_plugin::scheduler::MemoryPersistence), None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn record_started_and_load_all_round_trip() {
        let tmp = TempDir::new().unwrap();
        let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
        let id = QName::new("uni", "system.ttl_sweep");
        p.record_scheduled(&id, &Schedule::Manual)
            .expect("record_scheduled");
        p.record_started(&id, std::time::SystemTime::now())
            .expect("record_started");
        let loaded = p.load_all().expect("load_all");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].id.to_string(), "uni.system.ttl_sweep");
    }

    #[test]
    fn cancel_removes_the_record() {
        let tmp = TempDir::new().unwrap();
        let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
        let id = QName::new("uni", "system.ttl_sweep");
        p.record_scheduled(&id, &Schedule::Manual)
            .expect("record_scheduled");
        p.record_started(&id, std::time::SystemTime::now())
            .expect("record_started");
        p.cancel(&id).expect("cancel");
        assert!(p.load_all().expect("load_all").is_empty());
    }

    #[test]
    fn close_reopen_survives() {
        let tmp = TempDir::new().unwrap();
        let id = QName::new("uni", "system.ttl_sweep");
        {
            let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
            p.record_scheduled(&id, &Schedule::Manual)
                .expect("record_scheduled");
            p.record_started(&id, std::time::SystemTime::now())
                .expect("record_started");
        }
        let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
        let loaded = p.load_all().expect("load_all");
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].id.to_string(), "uni.system.ttl_sweep");
    }

    #[test]
    fn scheduler_persistence_for_in_memory_returns_no_sink() {
        let (p, sink) = scheduler_persistence_for_data_path(None);
        assert!(sink.is_none());
        assert!(p.load_all().expect("load_all").is_empty());
    }

    #[test]
    fn scheduler_persistence_for_local_path_returns_sink() {
        let tmp = TempDir::new().unwrap();
        let (_p, sink) = scheduler_persistence_for_data_path(Some(tmp.path()));
        assert!(sink.is_some());
    }

    #[test]
    fn periodic_schedule_survives_restart() {
        let tmp = TempDir::new().unwrap();
        let id = QName::new("myorg", "nightly");
        let schedule = Schedule::Periodic(std::time::Duration::from_secs(60));
        {
            let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
            p.record_scheduled(&id, &schedule)
                .expect("record_scheduled");
        }
        let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
        let loaded = p.load_all().expect("load_all");
        assert_eq!(loaded.len(), 1);
        match &loaded[0].schedule {
            Schedule::Periodic(d) => assert_eq!(*d, std::time::Duration::from_secs(60)),
            other => panic!("expected Periodic, got {other:?}"),
        }
        assert!(
            loaded[0].next_fire_at.is_some(),
            "next_fire_at should round-trip for Periodic"
        );
    }

    #[test]
    fn cron_schedule_survives_restart() {
        let tmp = TempDir::new().unwrap();
        let id = QName::new("myorg", "hourly");
        let schedule = Schedule::Cron(smol_str::SmolStr::new("0 0 * * * *"));
        {
            let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
            p.record_scheduled(&id, &schedule)
                .expect("record_scheduled");
        }
        let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
        let loaded = p.load_all().expect("load_all");
        assert_eq!(loaded.len(), 1);
        match &loaded[0].schedule {
            Schedule::Cron(expr) => assert_eq!(expr.as_str(), "0 0 * * * *"),
            other => panic!("expected Cron, got {other:?}"),
        }
    }

    #[test]
    fn once_schedule_survives_restart() {
        let tmp = TempDir::new().unwrap();
        let id = QName::new("myorg", "oneoff");
        let fire_at = std::time::SystemTime::now() + std::time::Duration::from_secs(3600);
        let schedule = Schedule::Once(fire_at);
        {
            let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
            p.record_scheduled(&id, &schedule)
                .expect("record_scheduled");
        }
        let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
        let loaded = p.load_all().expect("load_all");
        assert_eq!(loaded.len(), 1);
        match &loaded[0].schedule {
            Schedule::Once(at) => assert_eq!(*at, fire_at),
            other => panic!("expected Once, got {other:?}"),
        }
    }

    #[test]
    fn legacy_sidecar_without_schedule_falls_back_to_manual() {
        // Simulate a sidecar written by a pre-closure build that only
        // carried `qname` / `status` / `consecutive_failures`. The
        // `#[serde(default)]` annotations on the new fields should
        // make this deserialize cleanly with `Schedule::Manual`.
        let tmp = TempDir::new().unwrap();
        let sidecar_dir = tmp.path().join("_system");
        std::fs::create_dir_all(&sidecar_dir).unwrap();
        std::fs::write(
            sidecar_dir.join("background_jobs.json"),
            r#"[{"qname":"uni.system.ttl_sweep","status":"Pending","consecutive_failures":0}]"#,
        )
        .unwrap();
        let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
        let loaded = p.load_all().expect("legacy sidecar loads");
        assert_eq!(loaded.len(), 1);
        assert!(matches!(loaded[0].schedule, Schedule::Manual));
        assert!(loaded[0].next_fire_at.is_none());
    }

    #[test]
    fn a_finished_run_is_loaded_and_a_new_schedule_clears_it() {
        let tmp = TempDir::new().unwrap();
        let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
        let id = QName::new("myorg", "once");
        let now = std::time::SystemTime::now();
        let status = || p.load_all().expect("load_all")[0].status;
        p.record_scheduled(&id, &Schedule::Once(now)).unwrap();
        assert_eq!(status(), SchedulerJobStatus::Pending);
        p.record_started(&id, now).unwrap();
        assert_eq!(status(), SchedulerJobStatus::Running);
        p.record_finished(&id, now, true).unwrap();
        assert_eq!(status(), SchedulerJobStatus::Idle);
        p.record_scheduled(&id, &Schedule::Once(now)).unwrap();
        assert_eq!(status(), SchedulerJobStatus::Pending);
    }

    /// What a run leaves in the store is what `Scheduler::mark_finished`
    /// leaves in memory.
    #[test]
    fn a_run_stores_its_failures_and_the_next_instant() {
        let tmp = TempDir::new().unwrap();
        let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
        let id = QName::new("myorg", "hourly");
        let hour = std::time::Duration::from_secs(3600);
        let end = std::time::SystemTime::now();
        let stored = || p.load_all().expect("load_all").remove(0);
        p.record_scheduled(&id, &Schedule::Periodic(hour)).unwrap();
        for failures in 1..=2 {
            p.record_finished(&id, end + hour * failures, false)
                .unwrap();
            assert_eq!(stored().consecutive_failures, failures);
            assert_eq!(stored().next_fire_at, Some(end + hour * (failures + 1)));
        }
        p.record_finished(&id, end, true).unwrap();
        assert_eq!(stored().consecutive_failures, 0);
        assert_eq!(stored().next_fire_at, Some(end + hour));

        p.record_finished(&id, end, false).unwrap();
        p.record_scheduled(&id, &Schedule::Once(end)).unwrap();
        assert_eq!(stored().consecutive_failures, 0, "scheduled anew");
        p.record_finished(&id, end, true).unwrap();
        assert_eq!(stored().next_fire_at, None, "done");
    }

    /// A job cancelled while it runs is not written back by the end of the run,
    /// nor by a run that starts as it is cancelled.
    #[test]
    fn a_run_of_a_cancelled_job_does_not_bring_it_back() {
        let tmp = TempDir::new().unwrap();
        let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
        let id = QName::new("myorg", "nightly");
        let now = std::time::SystemTime::now();
        p.record_scheduled(&id, &Schedule::Manual).unwrap();
        p.record_started(&id, now).unwrap();
        p.cancel(&id).unwrap();
        p.record_finished(&id, now, false).unwrap();
        p.record_started(&id, now).unwrap();
        assert!(p.load_all().expect("load_all").is_empty());
    }

    #[test]
    fn record_scheduled_updates_existing_row() {
        let tmp = TempDir::new().unwrap();
        let p = SystemLabelSchedulerPersistence::new(tmp.path().to_path_buf());
        let id = QName::new("myorg", "nightly");
        p.record_scheduled(&id, &Schedule::Periodic(std::time::Duration::from_secs(60)))
            .unwrap();
        // Re-register with a different schedule — should overwrite,
        // not duplicate.
        p.record_scheduled(
            &id,
            &Schedule::Periodic(std::time::Duration::from_secs(120)),
        )
        .unwrap();
        let loaded = p.load_all().expect("load_all");
        assert_eq!(loaded.len(), 1);
        match &loaded[0].schedule {
            Schedule::Periodic(d) => assert_eq!(*d, std::time::Duration::from_secs(120)),
            other => panic!("expected Periodic(120s), got {other:?}"),
        }
    }
}
