// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A job scheduled to run once has run, also after the database is reopened.

// Rust guideline compliant

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use anyhow::Result;
use uni_db::Uni;
use uni_plugin::traits::background::{
    BackgroundJobProvider, ConcurrencyLimit, JobContext, JobDefinition, JobOutcome, RetryPolicy,
    Schedule,
};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};

/// Counts its runs.
struct Job {
    definition: JobDefinition,
    runs: Arc<AtomicUsize>,
}

impl BackgroundJobProvider for Job {
    fn definition(&self) -> &JobDefinition {
        &self.definition
    }

    fn execute(&self, _ctx: JobContext<'_>) -> Result<JobOutcome, FnError> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        Ok(JobOutcome::Done)
    }
}

fn register_job(db: &Uni, runs: &Arc<AtomicUsize>) -> Result<QName> {
    let id = QName::new("jobs", "once");
    let caps = CapabilitySet::from_iter_of([Capability::BackgroundJob { max_concurrent: 1 }]);
    let mut r = PluginRegistrar::new(PluginId::new("jobs"), &caps, db.plugin_registry());
    r.background_job(Arc::new(Job {
        definition: JobDefinition {
            id: id.clone(),
            // Only `periodic_schedule` below makes it due.
            schedule: Schedule::Manual,
            concurrency: ConcurrencyLimit::Exclusive,
            timeout: Duration::from_secs(5),
            retry: RetryPolicy::Never,
            docs: String::new(),
        },
        runs: Arc::clone(runs),
    }))?;
    r.commit_to_registry()?;
    Ok(id)
}

/// A `Once` job that ran does not run again after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_once_job_runs_once_across_a_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf-8 path");
    let runs = Arc::new(AtomicUsize::new(0));
    let mut seen = Vec::new();
    for open in 0..3 {
        let db = Uni::open(path).build().await?;
        let id = register_job(&db, &runs)?;
        if open == 0 {
            db.periodic_schedule(id, Schedule::Once(SystemTime::now()))?;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        seen.push(runs.load(Ordering::SeqCst));
        db.shutdown().await?;
    }
    assert_eq!(seen, [1, 1, 1], "runs in total after each open");
    Ok(())
}
