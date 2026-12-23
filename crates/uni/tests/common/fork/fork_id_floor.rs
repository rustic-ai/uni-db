// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A reopened fork never hands out an id it already used.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, UniConfig, Value};

use crate::constraint_keys::write;

/// Commits on a fork, reopens it and writes more; `lose` removes the fork's
/// id allocator file in between.
async fn fork_reopen(lose: bool, crash: bool) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf-8 path").to_string();
    let config = || UniConfig {
        disable_fork_sweeper: true,
        disable_fork_index_builder: true,
        ..UniConfig::default()
    };
    let count = async |s: &uni_db::Session, q: &str| -> Result<Value> {
        Ok(s.query(q).await?.rows()[0].values()[0].clone())
    };
    {
        let db = Uni::open(&path).config(config()).build().await?;
        db.schema()
            .label("N")
            .property("k", DataType::Int64)
            .apply()
            .await?;
        write(&db, &["UNWIND range(1, 5) AS i CREATE (:N {k: i})"]).await?;
        db.flush().await?;
        let fork = db.session().fork("f").await?;
        let tx = fork.tx().await?;
        tx.execute("UNWIND range(101, 150) AS i CREATE (:N {k: i})")
            .await?;
        tx.commit().await?;
        if crash {
            // Leak the handles, as a killed process leaves the files.
            let copy = tempfile::tempdir()?;
            copy_tree(dir.path(), copy.path())?;
            drop(fork);
            db.shutdown().await?;
            std::fs::remove_dir_all(dir.path())?;
            copy_tree(copy.path(), dir.path())?;
        } else {
            drop(fork);
            db.shutdown().await?;
        }
    }
    if lose {
        let mut removed = 0;
        for file in files(dir.path()) {
            if file.ends_with("id_allocator.json")
                && file.components().any(|c| c.as_os_str() == "forks")
            {
                std::fs::remove_file(&file)?;
                removed += 1;
            }
        }
        anyhow::ensure!(removed == 1, "removed {removed} fork allocator files");
    }
    let db = Uni::open(&path).config(config()).build().await?;
    let fork = db.session().fork("f").await?;
    let before = count(&fork, "MATCH (n:N) RETURN count(n)").await?;
    let tx = fork.tx().await?;
    tx.execute("UNWIND range(201, 250) AS i CREATE (:N {k: i})")
        .await?;
    tx.commit().await?;
    let mut seen = Vec::new();
    for flushed in [false, true] {
        if flushed {
            fork.flush().await?;
        }
        seen.push((
            count(&fork, "MATCH (n:N) RETURN count(n)").await?,
            count(&fork, "MATCH (n:N) RETURN count(DISTINCT id(n))").await?,
            count(
                &fork,
                "MATCH (n:N) WHERE n.k > 100 AND n.k < 200 RETURN count(n)",
            )
            .await?,
        ));
    }
    let want = (Value::Int(105), Value::Int(105), Value::Int(50));
    assert_eq!(
        (before, seen),
        (Value::Int(55), vec![want.clone(), want]),
        "(rows after reopen, [(rows, distinct ids, rows of the first commit); unflushed, flushed])"
    );
    Ok(())
}

fn files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                out.push(path);
            }
        }
    }
    out
}

fn copy_tree(from: &std::path::Path, to: &std::path::Path) -> Result<()> {
    for file in files(from) {
        let target = to.join(file.strip_prefix(from)?);
        std::fs::create_dir_all(target.parent().expect("inside a directory"))?;
        std::fs::copy(&file, target)?;
    }
    Ok(())
}

/// a fork closed with commits only in its WAL reuses no id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reopened_fork_reuses_no_id() -> Result<()> {
    fork_reopen(false, false).await
}

/// the same after a crash instead of a shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crashed_fork_reuses_no_id() -> Result<()> {
    fork_reopen(false, true).await
}

/// the same when the fork's allocator file was lost, which the primary's
/// open repairs from its replayed WAL.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_without_its_allocator_file_reuses_no_id() -> Result<()> {
    fork_reopen(true, true).await
}
