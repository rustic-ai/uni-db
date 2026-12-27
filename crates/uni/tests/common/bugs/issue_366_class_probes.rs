// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Probes for the #366 class: an operation reports `Err`, but effects it
//! already placed in shared state are made durable by a later, unrelated
//! operation.
//!
//! - Fork WAL: the fork writer shares `WriteAheadLog` (and so
//!   `restore_unflushed`) with primary.
//! - L0 merge after the WAL commit point: the outcome a caller sees must
//!   match what recovery replays.
//!
//! The schema-DDL face lives in `issue_366_catalog_draft`.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     -E 'test(issue_366_class)'

// Rust guideline compliant

use std::path::{Path, PathBuf};

use anyhow::{Result, ensure};
use uni_db::{DataType, Session, Uni, UniConfig, Value};

async fn open(path: &Path) -> Result<Uni> {
    Ok(Uni::open(path.to_string_lossy())
        .config(UniConfig {
            auto_flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?)
}

async fn values(s: &Session) -> Result<Vec<i64>> {
    let r = s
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

async fn create(s: &Session, n: i64) -> Result<()> {
    let tx = s.tx().await?;
    tx.execute(&format!("CREATE (:Probe {{n: {n}}})")).await?;
    tx.commit().await?;
    Ok(())
}

/// The single `wal_forks/<id>` directory under `root`.
fn find_fork_wal_dir(root: &Path) -> Result<PathBuf> {
    fn walk(p: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(rd) = std::fs::read_dir(p) {
            for e in rd.flatten() {
                let path = e.path();
                if path.is_dir() {
                    if path.parent().and_then(|x| x.file_name()) == Some("wal_forks".as_ref()) {
                        out.push(path.clone());
                    }
                    walk(&path, out);
                }
            }
        }
    }
    let mut found = Vec::new();
    walk(root, &mut found);
    ensure!(
        found.len() == 1,
        "expected one fork WAL dir, found {found:?}"
    );
    Ok(found.remove(0))
}

/// Fork variant of #366: reject `n = 2` on the fork (its WAL directory
/// replaced by a file), commit `n = 3` on the fork, shut down gracefully,
/// reopen the fork. Only `[1, 3]` was acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_class_fork_rejected_commit_absent_after_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    std::fs::create_dir_all(&path)?;
    let live;
    {
        let db = open(&path).await?;
        db.schema()
            .label("Probe")
            .property("n", DataType::Int64)
            .apply()
            .await?;
        let s = db.session();
        let fork = s.fork("f").await?;
        create(&fork, 1).await?;
        let wal = find_fork_wal_dir(&path)?;
        let saved = wal.with_extension("saved");

        let tx = fork.tx().await?;
        tx.execute("CREATE (:Probe {n: 2})").await?;
        std::fs::rename(&wal, &saved)?;
        std::fs::File::create_new(&wal)?;
        let result = tx.commit().await;
        std::fs::remove_file(&wal)?;
        std::fs::rename(&saved, &wal)?;
        ensure!(result.is_err(), "the fork commit must be rejected");

        create(&fork, 3).await?;
        live = values(&fork).await?;
        drop(fork);
        db.shutdown().await?;
    }
    let db = open(&path).await?;
    let fork = db.session().fork("f").await?;
    let recovered = values(&fork).await?;
    drop(fork);
    db.shutdown().await?;
    eprintln!("[issue_366_class fork] live={live:?} recovered={recovered:?}");
    assert_eq!(live, [1, 3], "the rejected commit must not be visible live");
    assert_eq!(
        recovered, live,
        "fork: a commit rejected before its WAL segment was written resurrected on reopen"
    );
    Ok(())
}

// ── K1 inverse: merge fails after the WAL commit point ───────────────────────

#[cfg(all(unix, feature = "failpoints"))]
const MERGE_CHILD: &str = "bugs::issue_366_class_probes::issue_366_class_merge_child_resilience";

/// Child: with SSI off, tx A creates an edge to `b` while tx B deletes `b`
/// and commits first. A's commit flushes its WAL segment, then the L0 merge
/// refuses the edge to a tombstoned endpoint. The child records A's commit
/// result in `<db>/../commit_a.txt` and aborts.
#[cfg(all(unix, feature = "failpoints"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "internal: child process entry point for the abort harness"]
async fn issue_366_class_merge_child_resilience() {
    let Some((_scenario, path)) = crate::crash_harness::child_env() else {
        return;
    };
    std::fs::create_dir_all(&path).unwrap();
    let db = Uni::open(path.to_string_lossy())
        .config(UniConfig {
            auto_flush_interval: None,
            ssi_enabled: false,
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    db.schema()
        .label("V")
        .property("id", DataType::String)
        .apply()
        .await
        .unwrap();
    let s = db.session();
    let tx = s.tx().await.unwrap();
    tx.execute("CREATE (:V {id: 'a'}), (:V {id: 'b'})")
        .await
        .unwrap();
    tx.commit().await.unwrap();
    db.flush().await.unwrap();

    let ta = s.tx().await.unwrap();
    ta.execute("MATCH (a:V {id: 'a'}), (b:V {id: 'b'}) CREATE (a)-[:R]->(b), (:V {id: 'c'})")
        .await
        .unwrap();
    let sb = db.session();
    let tb = sb.tx().await.unwrap();
    tb.execute("MATCH (b:V {id: 'b'}) DETACH DELETE b")
        .await
        .unwrap();
    tb.commit().await.unwrap();
    let res = ta.commit().await;
    let live_edges = s
        .query("MATCH ()-[r:R]->() RETURN count(r) AS c")
        .await
        .map(|r| r.rows()[0].get::<i64>("c").unwrap_or(-1))
        .unwrap_or(-2);
    let live_c = s
        .query("MATCH (c:V {id: 'c'}) RETURN count(c) AS c")
        .await
        .map(|r| r.rows()[0].get::<i64>("c").unwrap_or(-1))
        .unwrap_or(-2);
    let line = format!(
        "commit_a_err={} live_edges={live_edges} live_c={live_c} detail={:?}\n",
        res.is_err(),
        res.as_ref().err().map(|e| e.to_string())
    );
    std::fs::write(path.with_file_name("commit_a.txt"), line).unwrap();
    std::process::abort();
}

/// A commit whose WAL segment is durable must not be reported as failed:
/// the outcome the caller sees must match what recovery replays.
#[cfg(all(unix, feature = "failpoints"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_366_class_merge_failure_after_wal_matches_recovery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    crate::crash_harness::run_child_async(MERGE_CHILD, "merge", &path).await;
    let child = std::fs::read_to_string(dir.path().join("commit_a.txt"))?;
    let reopened = open(&path).await;
    let (recovered_edges, recovered_c) = match &reopened {
        Ok(db) => {
            let e = db
                .session()
                .query("MATCH ()-[r:R]->() RETURN count(r) AS c")
                .await?;
            let c = db
                .session()
                .query("MATCH (c:V {id: 'c'}) RETURN count(c) AS c")
                .await?;
            (
                Some(e.rows()[0].get::<i64>("c")?),
                Some(c.rows()[0].get::<i64>("c")?),
            )
        }
        Err(_) => (None, None),
    };
    eprintln!(
        "[issue_366_class merge] child: {} reopen_ok={} recovered_edges={recovered_edges:?} recovered_c={recovered_c:?} reopen_err={:?}",
        child.trim(),
        reopened.is_ok(),
        reopened.as_ref().err().map(|e| e.to_string())
    );
    let commit_err = child.contains("commit_a_err=true");
    assert!(reopened.is_ok(), "the store must reopen after the crash");
    if commit_err {
        assert_eq!(
            recovered_edges,
            Some(0),
            "a commit reported as failed must not appear after recovery"
        );
        assert_eq!(
            recovered_c,
            Some(0),
            "a commit reported as failed must not appear after recovery (its vertex)"
        );
    }
    Ok(())
}
