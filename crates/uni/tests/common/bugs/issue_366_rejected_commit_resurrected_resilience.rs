// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Issue #366: a transaction whose commit was rejected because its WAL segment
//! could not be written resurrects on recovery once a later commit succeeds.
//!
//! `Writer::commit_transaction_l0_sequenced` appends the transaction's
//! mutations to the WAL buffer (`Wal::append_commit`) and then flushes it. When
//! the segment `put` fails, `Wal::flush_inner` puts the batch back in the
//! buffer (`restore_unflushed`) and the commit returns an error: the
//! transaction is never merged into L0, so live reads do not see it. The
//! restored batch is still in the buffer, though, so the next successful
//! commit's flush writes it into its segment, and WAL replay applies it.
//!
//! The rejection is real I/O, not a mock: the `wal` directory is swapped for a
//! regular file while the commit runs, so the segment `put` cannot create its
//! file. The crash is a real `SIGABRT` in a child process (see
//! `crash_harness.rs`), so recovery sees only what was durable.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     -E 'test(issue_366)'

// Rust guideline compliant

#![cfg(all(unix, feature = "failpoints"))]

use std::path::{Path, PathBuf};

use anyhow::{Result, ensure};
use uni_db::{DataType, Uni, UniConfig, Value};
use uni_store::runtime::wal::{Mutation, decode_segment};

const CHILD: &str = "bugs::issue_366_rejected_commit_resurrected_resilience::issue_366_child";

async fn open(path: &Path) -> Result<Uni> {
    Ok(Uni::open(path.to_string_lossy())
        .config(UniConfig {
            auto_flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?)
}

async fn values(db: &Uni) -> Result<Vec<i64>> {
    let r = db
        .session()
        .query("MATCH (p:Probe) RETURN p.n AS n ORDER BY n")
        .await?;
    r.rows()
        .iter()
        .map(|row| match row.value("n") {
            Some(Value::Int(n)) => Ok(*n),
            other => anyhow::bail!("expected Int, got {other:?}"),
        })
        .collect()
}

async fn create(db: &Uni, n: i64) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(&format!("CREATE (:Probe {{n: {n}}})")).await?;
    tx.commit().await?;
    Ok(())
}

/// How the `Probe {n: 2}` commit is made to fail.
#[derive(Clone, Copy)]
enum Rejection {
    /// The WAL directory is a regular file, so the segment put fails.
    NoSegment,
    /// The segment put lands, then reports failure (a timeout after the
    /// store accepted the write), via `wal::put-landed-then-fail`.
    LandedThenFailed,
}

/// Commit `Probe {n: 1}`, flush it, then attempt `Probe {n: 2}` with the WAL
/// directory replaced by a regular file so the segment cannot be created.
/// Asserts the commit is rejected and invisible.
async fn seed_and_reject(path: &Path) -> Result<Uni> {
    seed_and_reject_with(path, Rejection::NoSegment).await
}

async fn seed_and_reject_with(path: &Path, how: Rejection) -> Result<Uni> {
    let db = open(path).await?;
    db.schema()
        .label("Probe")
        .property("n", DataType::Int64)
        .apply()
        .await?;
    create(&db, 1).await?;
    db.flush().await?;

    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Probe {n: 2})").await?;
    let result = match how {
        Rejection::NoSegment => {
            let wal = path.join("wal");
            let saved = path.join("wal.saved");
            std::fs::rename(&wal, &saved)?;
            std::fs::File::create_new(&wal)?;
            let result = tx.commit().await;
            std::fs::remove_file(&wal)?;
            std::fs::rename(&saved, &wal)?;
            result
        }
        Rejection::LandedThenFailed => {
            fail::cfg("wal::put-landed-then-fail", "1*return").map_err(anyhow::Error::msg)?;
            let result = tx.commit().await;
            fail::remove("wal::put-landed-then-fail");
            result
        }
    };
    ensure!(result.is_err(), "the commit must be rejected");
    ensure!(
        values(&db).await? == [1],
        "the rejected commit must not be visible live"
    );
    Ok(db)
}

/// Child entry point. Never returns normally: every scenario aborts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "internal: child process entry point for the abort harness"]
async fn issue_366_child() {
    let Some((scenario, path)) = crate::crash_harness::child_env() else {
        return;
    };
    std::fs::create_dir_all(&path).unwrap();
    let how = if scenario.starts_with("ambiguous-") {
        Rejection::LandedThenFailed
    } else {
        Rejection::NoSegment
    };
    let db = seed_and_reject_with(&path, how).await.unwrap();
    match scenario.as_str() {
        "ambiguous-later-commit" => {
            create(&db, 3).await.unwrap();
            assert_eq!(values(&db).await.unwrap(), [1, 3]);
        }
        "ambiguous-reject-only" => {}
        "later-commit" => {
            create(&db, 3).await.unwrap();
            assert_eq!(values(&db).await.unwrap(), [1, 3]);
        }
        "retry" => {
            create(&db, 2).await.unwrap();
            assert_eq!(values(&db).await.unwrap(), [1, 2]);
        }
        // Control: nothing flushes the WAL after the rejection.
        "reject-only" => {}
        other => crate::crash_harness::unknown_scenario("issue_366_child", other),
    }
    std::process::abort();
}

/// The values of `Probe.n` inserted by each durable WAL segment, in LSN order.
fn segment_probe_values(path: &Path) -> Result<Vec<(u64, Vec<i64>)>> {
    let mut segments: Vec<PathBuf> = std::fs::read_dir(path.join("wal"))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "wal"))
        .collect();
    segments.sort();
    let mut out = Vec::new();
    for seg in segments {
        let segment = decode_segment(&std::fs::read(&seg)?)
            .map_err(|e| anyhow::anyhow!("{}: {e}", seg.display()))?;
        let ns = segment
            .mutations
            .iter()
            .filter_map(|m| match m {
                Mutation::InsertVertex { properties, .. } => match properties.get("n") {
                    Some(Value::Int(n)) => Some(*n),
                    _ => None,
                },
                _ => None,
            })
            .collect();
        out.push((segment.lsn, ns));
    }
    Ok(out)
}

async fn crash_then_recover(scenario: &str, expected: &[i64]) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    crate::crash_harness::run_child_async(CHILD, scenario, &path).await;

    let segments = segment_probe_values(&path)?;
    eprintln!("[issue_366 {scenario}] durable WAL segments (lsn, Probe.n inserted): {segments:?}");

    let db = open(&path).await?;
    let recovered = values(&db).await?;
    db.flush().await?;
    db.shutdown().await?;
    let db = open(&path).await?;
    let again = values(&db).await?;
    db.shutdown().await?;
    eprintln!(
        "[issue_366 {scenario}] expected={expected:?} recovered={recovered:?} after flush+reopen={again:?}"
    );

    assert_eq!(
        recovered, expected,
        "recovery must yield exactly the state of the last successful commit; \
         a commit rejected before its WAL segment was written resurrected \
         (durable segments: {segments:?})"
    );
    assert_eq!(again, expected, "state changed across flush + reopen");
    Ok(())
}

/// Reject `n = 2`, then commit an unrelated `n = 3`, crash, recover: only
/// `[1, 3]` was ever acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_rejected_commit_absent_after_later_commit_and_crash() -> Result<()> {
    crash_then_recover("later-commit", &[1, 3]).await
}

/// Reject `n = 2`, retry the same logical write successfully, crash, recover:
/// one `n = 2`, not two.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_retried_commit_not_duplicated_after_crash() -> Result<()> {
    crash_then_recover("retry", &[1, 2]).await
}

/// Control: with no later WAL flush, the rejected commit does not recover.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_control_rejected_commit_alone_does_not_recover() -> Result<()> {
    crash_then_recover("reject-only", &[1]).await
}

/// Ambiguous put: the rejected commit's segment landed although the put
/// reported failure. A later commit, a crash, and recovery must give
/// `[1, 3]`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_ambiguous_put_rejected_commit_absent_after_later_commit() -> Result<()> {
    crash_then_recover("ambiguous-later-commit", &[1, 3]).await
}

/// Ambiguous put with nothing after it: the landed segment of a commit the
/// caller was told failed must not replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_ambiguous_put_rejected_commit_alone_does_not_recover() -> Result<()> {
    crash_then_recover("ambiguous-reject-only", &[1]).await
}

/// Graceful variant: reject `n = 2`, then shut down (which flushes and seals
/// the WAL) with no later commit, and reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_rejected_commit_absent_after_graceful_shutdown() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    std::fs::create_dir_all(&path)?;
    let db = seed_and_reject(&path).await?;
    db.shutdown().await?;
    let segments = segment_probe_values(&path)?;
    let db = open(&path).await?;
    let recovered = values(&db).await?;
    db.shutdown().await?;
    eprintln!("[issue_366 shutdown] segments={segments:?} recovered={recovered:?}");
    assert_eq!(
        recovered,
        [1],
        "a rejected commit resurrected through the shutdown path (segments: {segments:?})"
    );
    Ok(())
}
