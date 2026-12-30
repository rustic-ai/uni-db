// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a scheduled job keeps when the database is reopened: that it ran, its
//! provider, when it is due and how often it failed.
//!
//! A test here waits for a job through a channel that the job writes to. The
//! wait has a limit, which only a job that never runs reaches.

// Rust guideline compliant

use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use futures::FutureExt;
use serde_json::json;
use tokio::sync::mpsc;
use uni_db::{Uni, UniError};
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

/// Reports each of its runs.
struct Probe {
    definition: JobDefinition,
    runs: mpsc::UnboundedSender<()>,
}

impl BackgroundJobProvider for Probe {
    fn definition(&self) -> &JobDefinition {
        &self.definition
    }

    fn execute(&self, _ctx: JobContext<'_>) -> Result<JobOutcome, FnError> {
        // A test that has seen enough no longer listens.
        let _ = self.runs.send(());
        Ok(JobOutcome::Done)
    }
}

type Runs = mpsc::UnboundedReceiver<()>;

/// Registers the providers `jobs.<local>` and returns the runs of each.
fn register_probes<const N: usize>(db: &Uni, locals: [&str; N]) -> Result<[Runs; N]> {
    let caps = CapabilitySet::from_iter_of([Capability::BackgroundJob { max_concurrent: 1 }]);
    let mut registrar = PluginRegistrar::new(PluginId::new("jobs"), &caps, db.plugin_registry());
    let mut runs = Vec::new();
    for local in locals {
        let (sender, receiver) = mpsc::unbounded_channel();
        registrar.background_job(Arc::new(Probe {
            definition: JobDefinition {
                id: QName::new("jobs", local),
                schedule: Schedule::Manual,
                concurrency: ConcurrencyLimit::Exclusive,
                timeout: Duration::from_secs(5),
                retry: RetryPolicy::Never,
                docs: String::new(),
            },
            runs: sender,
        }))?;
        runs.push(receiver);
    }
    registrar.commit_to_registry()?;
    Ok(runs.try_into().expect("one receiver per name"))
}

/// Waits for the next run of a job.
///
/// # Panics
///
/// Panics when the job does not run.
async fn next_run(runs: &mut Runs, job: &str) {
    match tokio::time::timeout(Duration::from_secs(30), runs.recv()).await {
        Ok(Some(())) => {}
        Ok(None) => panic!("{job}: its provider is gone"),
        Err(_) => panic!("{job} never ran"),
    }
}

async fn schedule(db: &Uni, name: &str, kind: &str, arg: &str) -> uni_db::Result<()> {
    let call = format!(
        "CALL uni.periodic.schedule('{name}', '{kind}', '{arg}') YIELD registered RETURN registered"
    );
    db.session().run(call).await.map(|_| ())
}

/// The names in the job list, as text.
fn listed(db: &Uni) -> Vec<String> {
    let jobs = db.periodic_list();
    jobs.iter().map(|job| job.id.to_string()).collect()
}

/// A name given as text reaches the provider of that name, wherever the
/// provider's own id puts its dots: here `("jobs", "nightly.probe")`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_scheduled_by_text_runs_before_and_after_a_restart() -> Result<()> {
    for local in ["probe", "nightly.probe", "nightly.eu.probe"] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().to_str().expect("utf-8 path");
        let name = format!("jobs.{local}");

        let db = Uni::open(path).build().await?;
        let [mut runs] = register_probes(&db, [local])?;
        schedule(&db, &name, "periodic", "1").await?;
        next_run(&mut runs, &name).await;
        db.shutdown().await?;

        let db = Uni::open(path).build().await?;
        let [mut runs] = register_probes(&db, [local])?;
        next_run(&mut runs, &format!("{name}, reopened,")).await;
        db.shutdown().await?;
    }
    Ok(())
}

/// The same for a job that was scheduled from Rust under the provider's id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_scheduled_by_id_runs_after_a_restart() -> Result<()> {
    for local in ["probe", "nightly.probe"] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().to_str().expect("utf-8 path");

        let db = Uni::open(path).build().await?;
        let [mut runs] = register_probes(&db, [local])?;
        db.periodic_schedule(
            QName::new("jobs", local),
            Schedule::Periodic(Duration::from_secs(1)),
        )?;
        next_run(&mut runs, local).await;
        db.shutdown().await?;

        let db = Uni::open(path).build().await?;
        let [mut runs] = register_probes(&db, [local])?;
        next_run(&mut runs, &format!("{local}, reopened,")).await;
        db.shutdown().await?;
    }
    Ok(())
}

/// Text cancels a job that was scheduled from Rust, and scheduling it by text
/// changes that job rather than adding a second one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn text_and_id_name_the_same_job() -> Result<()> {
    for local in ["probe", "nightly.probe"] {
        let db = Uni::in_memory().build().await?;
        let _runs = register_probes(&db, [local])?;
        let name = format!("jobs.{local}");
        let hourly = Schedule::Periodic(Duration::from_secs(3600));
        db.periodic_schedule(QName::new("jobs", local), hourly)?;
        schedule(&db, &name, "periodic", "7200").await?;
        assert_eq!(listed(&db), [name.clone()], "one job");

        let cancelled = db
            .session()
            .run(format!(
                "CALL uni.periodic.cancel('{name}') YIELD cancelled RETURN cancelled"
            ))
            .await?;
        assert!(cancelled.rows()[0].get::<bool>("cancelled")?, "{name}");
        db.shutdown().await?;
    }
    Ok(())
}

/// The jobs the database brings can be scheduled by the name they are
/// documented under. Their work is not needed here, only that one is found: a
/// job without a provider fails at each run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_built_in_job_is_found_by_its_name() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let [mut control] = register_probes(&db, ["control"])?;
    schedule(&db, "uni.system.statistics_refresh", "manual", "").await?;
    schedule(&db, "jobs.control", "periodic", "1").await?;
    // Both are given to their providers by one driver, the manual job first:
    // it is due at once, and the control a second later.
    next_run(&mut control, "jobs.control").await;
    let jobs = db.periodic_list();
    let job = jobs
        .iter()
        .find(|job| job.id.to_string() == "uni.system.statistics_refresh")
        .expect("listed");
    assert!(job.last_started_at.is_some(), "never dispatched: {job:?}");
    assert_eq!(job.consecutive_failures, 0, "{job:?}");
    db.shutdown().await?;
    Ok(())
}

/// A name that no provider has is refused as an argument, by text and from
/// Rust, and is not a job afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_nobody_provides_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let _runs = register_probes(&db, ["probe"])?;
    let mut accepted = Vec::new();
    for name in ["jobs.prob", "no.such.job"] {
        match schedule(&db, name, "manual", "").await {
            Ok(()) => accepted.push(name),
            Err(err) => {
                assert!(err.to_string().contains(name), "{err}");
                assert!(matches!(err, UniError::InvalidArgument { .. }), "{err:?}");
            }
        }
        let err = db
            .periodic_schedule(QName::parse(name)?, Schedule::Manual)
            .expect_err("nobody provides it");
        assert!(matches!(err, UniError::InvalidArgument { .. }), "{err:?}");
    }
    assert!(accepted.is_empty(), "accepted: {accepted:?}");
    assert!(listed(&db).is_empty(), "{:?}", listed(&db));
    db.shutdown().await?;
    Ok(())
}

const YEAR: Duration = Duration::from_secs(365 * 24 * 3600);

/// Leaves a store at `path` whose one job, `jobs.stored`, has the period
/// `YEAR`, and lets `edit` change the job's stored record.
async fn store_job(path: &Path, edit: impl FnOnce(&mut serde_json::Value)) -> Result<()> {
    let db = Uni::open(path.to_str().expect("utf-8 path"))
        .build()
        .await?;
    let _runs = register_probes(&db, ["stored"])?;
    db.periodic_schedule(QName::new("jobs", "stored"), Schedule::Periodic(YEAR))?;
    db.shutdown().await?;

    let file = path.join("_system").join("background_jobs.json");
    let mut jobs: serde_json::Value = serde_json::from_slice(&std::fs::read(&file)?)?;
    assert_eq!(jobs[0]["qname"], "jobs.stored", "{jobs}");
    assert_eq!(
        jobs[0]["schedule"],
        json!({"Periodic": {"secs": YEAR.as_secs(), "nanos": 0}}),
        "{jobs}"
    );
    edit(&mut jobs[0]);
    std::fs::write(&file, serde_json::to_vec(&jobs)?)?;
    Ok(())
}

/// `seconds` from now, as a stored instant and as the instant itself.
fn instant(seconds: i64) -> (serde_json::Value, SystemTime) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after 1970")
        .as_secs();
    let at = now.saturating_add_signed(seconds);
    (
        json!({"secs_since_epoch": at, "nanos_since_epoch": 0}),
        UNIX_EPOCH + Duration::from_secs(at),
    )
}

/// A stored period that reaches beyond the clock leaves its job without a next
/// run. The open computed that run, panicked, and did so at every attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_period_beyond_the_clock_does_not_stop_the_open() -> Result<()> {
    let dir = tempfile::tempdir()?;
    store_job(dir.path(), |job| {
        job["schedule"]["Periodic"]["secs"] = json!(u64::MAX);
        job["next_fire_at"] = json!(null);
    })
    .await?;

    let path = dir.path().to_str().expect("utf-8 path");
    let open = AssertUnwindSafe(Uni::open(path).build()).catch_unwind();
    let Ok(db) = open.await else {
        anyhow::bail!("the open panicked");
    };
    let db = db?;
    let [mut stored, mut control] = register_probes(&db, ["stored", "control"])?;
    assert_eq!(listed(&db), ["jobs.stored"]);
    schedule(&db, "jobs.control", "periodic", "1").await?;
    next_run(&mut control, "jobs.control").await;
    assert!(stored.try_recv().is_err(), "a job without a next run ran");
    db.shutdown().await?;
    Ok(())
}

/// A job that became due while the database was closed runs once after the
/// open, and then has its period again. The period began anew at each open, so
/// a job whose period is longer than the process lives never ran.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_due_while_closed_runs_once_after_the_open() -> Result<()> {
    let dir = tempfile::tempdir()?;
    store_job(dir.path(), |job| job["next_fire_at"] = instant(-60).0).await?;
    let path = dir.path().to_str().expect("utf-8 path");

    let db = Uni::open(path).build().await?;
    let [mut stored, mut control] = register_probes(&db, ["stored", "control"])?;
    next_run(&mut stored, "jobs.stored, due before the open,").await;
    // A second run would come at the next tick, and the control's first run is
    // ten ticks away.
    schedule(&db, "jobs.control", "periodic", "1").await?;
    next_run(&mut control, "jobs.control").await;
    assert!(stored.try_recv().is_err(), "it ran twice in one open");
    db.shutdown().await?;

    let db = Uni::open(path).build().await?;
    let [mut stored, mut control] = register_probes(&db, ["stored", "control"])?;
    // Two runs: the first may share its tick with a wrong one of the other job.
    next_run(&mut control, "jobs.control, reopened,").await;
    next_run(&mut control, "jobs.control, reopened,").await;
    assert!(stored.try_recv().is_err(), "its next run is a year away");
    db.shutdown().await?;
    Ok(())
}

/// A job keeps the instant of its next run and its count of failures.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_keeps_its_next_run_and_failures() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (stored, due) = instant(1_000);
    store_job(dir.path(), |job| {
        job["status"] = json!("FailedRetrying");
        job["consecutive_failures"] = json!(3);
        job["next_fire_at"] = stored;
    })
    .await?;

    let db = Uni::open(dir.path().to_str().expect("utf-8 path"))
        .build()
        .await?;
    let jobs = db.periodic_list();
    assert_eq!(jobs.len(), 1, "{jobs:?}");
    assert_eq!(
        (jobs[0].next_fire_at, jobs[0].consecutive_failures),
        (Some(due), 3),
        "{jobs:?}"
    );
    db.shutdown().await?;
    Ok(())
}

/// A period of nothing, and one with no first run, are refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_impossible_period_is_refused() -> Result<()> {
    let mut wrong = Vec::new();
    for period in ["0", "9223372036854775807", "18446744073709551615"] {
        let db = Uni::in_memory().build().await?;
        let _runs = register_probes(&db, ["probe"])?;
        let call = schedule(&db, "jobs.probe", "periodic", period);
        match AssertUnwindSafe(call).catch_unwind().await {
            Err(_) => wrong.push(format!("{period}: panicked")),
            Ok(Ok(())) => wrong.push(format!("{period}: accepted")),
            Ok(Err(_)) if listed(&db).is_empty() => {}
            Ok(Err(err)) => wrong.push(format!("{period}: a job after {err}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
