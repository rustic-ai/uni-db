// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An operation that waits for background flushes ends under steady writes.
//!
//! Such an operation needs the flushes begun before it, or none in flight. Both
//! used to be a wait for the pending count to reach zero, which a writer that
//! keeps a next flush pending never lets it do: creating a fork took its whole
//! 10 s allowance, and a flush, a schema change or a snapshot failed once
//! `flush_drain_timeout` had passed.
//!
//! Both allowances are far above [`LIMIT`] here, so an operation that ends only
//! by using one up fails its test.

// Rust guideline compliant

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use uni_db::{DataType, Uni, UniConfig};

/// How long one operation may take: well past what any needs on a slow machine.
const LIMIT: Duration = Duration::from_secs(45);
/// Commits made before the first operation. Each flush takes longer than the one
/// before it as the tables gain versions; by now the next one is due before the
/// last has ended, so there is always one pending.
const WARM_UP: u64 = 2_500;
/// How often each operation runs.
const ROUNDS: usize = 3;

/// A database whose every fourth change makes a background flush due.
async fn open(dir: &std::path::Path) -> Result<Uni> {
    let config = UniConfig {
        auto_flush_threshold: 4,
        commit_timeout: Duration::from_secs(120),
        flush_drain_timeout: Duration::from_secs(600),
        drop_fork_drain_timeout: Duration::from_secs(600),
        ..Default::default()
    };
    let db = Uni::open(dir.to_str().context("path")?)
        .config(config)
        .build()
        .await?;
    db.schema()
        .label("Item")
        .property("seq", DataType::Int64)
        .apply()
        .await?;
    Ok(db)
}

/// Commits one item at a time until stopped.
struct Writes {
    stop: Arc<AtomicBool>,
    done: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<Result<()>>,
}

impl Writes {
    /// Starts writing, and returns once [`WARM_UP`] items are committed.
    async fn start(db: &Uni) -> Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let done = Arc::new(AtomicU64::new(0));
        let session = db.session();
        let (stopped, count) = (Arc::clone(&stop), Arc::clone(&done));
        let task = tokio::spawn(async move {
            while !stopped.load(Ordering::Relaxed) {
                let seq = count.load(Ordering::Relaxed);
                let tx = session.tx().await?;
                tx.execute(&format!("CREATE (:Item {{seq: {seq}}})"))
                    .await?;
                tx.commit().await?;
                count.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        });
        let writes = Self { stop, done, task };
        while writes.committed() < WARM_UP {
            ensure!(!writes.task.is_finished(), "the writer stopped early");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(writes)
    }

    fn committed(&self) -> u64 {
        self.done.load(Ordering::Relaxed)
    }

    /// Stops writing and returns how many items were committed.
    async fn finish(self) -> Result<u64> {
        self.stop.store(true, Ordering::Relaxed);
        self.task.await??;
        Ok(self.done.load(Ordering::Relaxed))
    }
}

/// Awaits `operation`, failing when it takes longer than [`LIMIT`].
async fn within<T, E>(what: &str, operation: impl Future<Output = Result<T, E>>) -> Result<T>
where
    E: Into<anyhow::Error>,
{
    tokio::time::timeout(LIMIT, operation)
        .await
        .with_context(|| format!("{what} did not end under steady writes"))?
        .map_err(Into::into)
        .with_context(|| format!("{what} failed under steady writes"))
}

async fn count_items(db: &Uni) -> Result<u64> {
    let rows = db
        .session()
        .query("MATCH (n:Item) RETURN count(n) AS c")
        .await?;
    Ok(u64::try_from(rows.rows()[0].get::<i64>("c")?)?)
}

/// Every item is there, now and after the database is opened again.
async fn holds_after_reopening(db: Uni, dir: &std::path::Path, items: u64) -> Result<()> {
    ensure!(count_items(&db).await? == items, "rows lost before closing");
    db.shutdown().await?;
    let db = open(dir).await?;
    ensure!(count_items(&db).await? == items, "rows lost by reopening");
    db.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_ends_under_steady_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    let writes = Writes::start(&db).await?;
    for _ in 0..ROUNDS {
        within("flush", db.flush()).await?;
    }
    let items = writes.finish().await?;
    holds_after_reopening(db, dir.path(), items).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_is_created_under_steady_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    let writes = Writes::start(&db).await?;
    for round in 0..ROUNDS {
        let before = writes.committed();
        let fork = within("fork", async {
            db.session().fork(format!("f{round}")).await
        })
        .await?;
        let seen = fork.query("MATCH (n:Item) RETURN count(n) AS c").await?;
        let seen = u64::try_from(seen.rows()[0].get::<i64>("c")?)?;
        ensure!(seen >= before, "the fork lacks commits made before it");
    }
    let items = writes.finish().await?;
    holds_after_reopening(db, dir.path(), items).await
}

/// By the schema builder and by Cypher; the second kind also changes the label
/// being written to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_schema_change_ends_under_steady_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    let writes = Writes::start(&db).await?;
    for round in 0..ROUNDS {
        within("a new label", async {
            db.schema()
                .label(&format!("Label{round}"))
                .property("a", DataType::Int64)
                .apply()
                .await
        })
        .await?;
        within("a new property", async {
            db.schema()
                .label("Item")
                .property_nullable(&format!("p{round}"), DataType::Int64)
                .apply()
                .await
        })
        .await?;
        within("a new label by Cypher", async {
            let tx = db.session().tx().await?;
            tx.execute(&format!("CREATE LABEL Cypher{round} (a INT)"))
                .await?;
            tx.commit().await
        })
        .await?;
    }
    let items = writes.finish().await?;
    holds_after_reopening(db, dir.path(), items).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_is_made_and_deleted_under_steady_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    let writes = Writes::start(&db).await?;
    for round in 0..ROUNDS {
        let id = within("create_snapshot", db.create_snapshot(&format!("s{round}"))).await?;
        within("delete_snapshot", db.delete_snapshot(&id)).await?;
    }
    let items = writes.finish().await?;
    holds_after_reopening(db, dir.path(), items).await
}

/// A restore refuses commits that read before it, so the writer may end early.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_is_restored_under_steady_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    let writes = Writes::start(&db).await?;
    let id = within("create_snapshot", db.create_snapshot("before")).await?;
    let restored = within("restore_snapshot", db.restore_snapshot(&id)).await;
    // Stopped by the restore, or by us: what the writer reports is not at stake.
    writes.stop.store(true, Ordering::Relaxed);
    let _ = writes.task.await?;
    restored?;
    db.flush().await?;
    ensure!(count_items(&db).await? >= WARM_UP, "rows lost");
    db.shutdown().await?;
    Ok(())
}
