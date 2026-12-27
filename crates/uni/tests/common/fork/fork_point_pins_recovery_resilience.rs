// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Crashes and races around the pins of forks.
//!
//! A pin is made before its branch and removed after it. So a crash may leave
//! a pin that nothing needs, which recovery removes, but never a branch whose
//! start a cleanup may take.
//!
//! The failpoint registry belongs to the process, so these run only where each
//! test has one: `cargo nextest run -p uni-db --features failpoints
//! --run-ignored all -E 'test(fork_point_pins_recovery)'`.

// Rust guideline compliant

#![cfg(feature = "failpoints")]

use std::path::Path;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use anyhow::Result;
use uni_db::Uni;

use super::fork_point_pins::{
    SEEDED, as_an_earlier_release, check_forks, check_no_refs, clean_up, forget_branches,
    fork_twice, is_marked_pinned, open, people, pins, seed,
};

/// Opens the store in `root` and runs `op` until it panics at `seam`. The store
/// is dropped, not shut down.
async fn crash_at<F, Fut>(root: &Path, seam: &str, action: &str, op: F) -> Result<()>
where
    F: FnOnce(Arc<Uni>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    let db = Arc::new(open(root.to_str().unwrap()).await?);
    let shared = Arc::clone(&db);
    fail::cfg(seam, action).unwrap();
    let end = tokio::spawn(async move { op(shared).await }).await;
    fail::remove(seam);
    assert!(end.is_err(), "{seam} was not reached");
    drop(db);
    Ok(())
}

/// A closed store with [`seed`] and, if `forked`, [`fork_twice`].
async fn store(forked: bool) -> Result<tempfile::TempDir> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path().to_str().unwrap()).await?;
    seed(&db).await?;
    if forked {
        fork_twice(&db).await?;
    }
    db.shutdown().await?;
    Ok(dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "failpoint crash injection; run with --features failpoints"]
async fn a_crash_between_pin_and_branch_leaves_nothing() -> Result<()> {
    // At the first branch, and at a later one.
    for action in ["panic", "1*off->panic"] {
        let dir = store(false).await?;
        crash_at(
            dir.path(),
            "fork::branch-after-pin",
            action,
            |db| async move {
                let _ = db.session().fork("f").await;
            },
        )
        .await?;
        let (found, wanted) = pins(dir.path())?;
        assert_eq!(found.len(), wanted.len() + 1, "one pin without a branch");

        let db = open(dir.path().to_str().unwrap()).await?;
        assert!(db.list_forks().await.is_empty());
        check_no_refs(dir.path())?;
        fork_twice(&db).await?;
        check_forks(&db).await?;
        db.shutdown().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "failpoint crash injection; run with --features failpoints"]
async fn a_crash_between_branch_and_pin_ends_in_a_complete_drop() -> Result<()> {
    let dir = store(false).await?;
    let db = open(dir.path().to_str().unwrap()).await?;
    drop(db.session().fork("f").await?);
    db.shutdown().await?;
    crash_at(
        dir.path(),
        "fork::branch-before-unpin",
        "panic",
        |db| async move {
            let _ = db.drop_fork("f").await;
        },
    )
    .await?;
    let (found, wanted) = pins(dir.path())?;
    assert_eq!(found.len(), wanted.len() + 1, "one pin without a branch");

    let db = open(dir.path().to_str().unwrap()).await?;
    assert!(db.list_forks().await.is_empty());
    check_no_refs(dir.path())?;
    db.shutdown().await?;
    Ok(())
}

/// The pass over existing forks is on record only when it is complete.
///
/// The pass works on several tables at once, so a crash after the first pin of
/// one table does not stop a pin another is writing. Within a table it makes one
/// after the other: with two forks off main, the second pin is always missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "failpoint crash injection; run with --features failpoints"]
async fn an_interrupted_pass_runs_again_at_the_next_open() -> Result<()> {
    for (seam, complete) in [
        ("fork::pin-pass-after-pin", false),
        ("fork::pin-pass-before-mark", true),
    ] {
        let dir = store(true).await?;
        let db = open(dir.path().to_str().unwrap()).await?;
        drop(db.session().fork("second").await?);
        db.shutdown().await?;
        as_an_earlier_release(dir.path())?;
        let uri = dir.path().to_str().unwrap().to_string();
        fail::cfg(seam, "panic").unwrap();
        let end = tokio::spawn(async move { open(&uri).await.map(drop) }).await;
        fail::remove(seam);
        assert!(end.is_err(), "{seam} was not reached");
        let (found, wanted) = pins(dir.path())?;
        assert!(!found.is_empty(), "{seam}");
        assert_eq!(found == wanted, complete, "{seam}: {found:?}");
        assert!(!is_marked_pinned(dir.path())?, "{seam}");

        let db = open(dir.path().to_str().unwrap()).await?;
        let (found, wanted) = pins(dir.path())?;
        assert_eq!(found, wanted, "{seam}");
        assert!(is_marked_pinned(dir.path())?, "{seam}");
        clean_up(&db).await?;
        check_forks(&db).await?;
        db.shutdown().await?;
    }
    Ok(())
}

/// Recovery of a drop finds the branches the fork did not record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "failpoint crash injection; run with --features failpoints"]
async fn recovery_deletes_branches_that_were_never_recorded() -> Result<()> {
    let dir = store(false).await?;
    let db = open(dir.path().to_str().unwrap()).await?;
    drop(db.session().fork("f").await?);
    db.shutdown().await?;
    forget_branches(dir.path(), "f")?;
    crash_at(
        dir.path(),
        "fork::drop-after-begin",
        "panic",
        |db| async move {
            let _ = db.drop_fork("f").await;
        },
    )
    .await?;
    assert!(!pins(dir.path())?.0.is_empty(), "the drop had begun only");
    let db = open(dir.path().to_str().unwrap()).await?;
    assert!(db.list_forks().await.is_empty());
    check_no_refs(dir.path())?;
    db.shutdown().await?;
    Ok(())
}

/// A fork reads the versions it will start from long before it has branches.
/// A cleanup in between leaves them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "failpoint race; run with --features failpoints"]
async fn cleanup_leaves_what_a_fork_being_made_starts_from() -> Result<()> {
    const SEAM: &str = "fork::create-before-begin";
    let dir = store(false).await?;
    let db = Arc::new(open(dir.path().to_str().unwrap()).await?);
    let (reached, at_seam) = mpsc::channel();
    let (resume, resumed) = mpsc::channel::<()>();
    let resumed = Mutex::new(resumed);
    fail::cfg_callback(SEAM, move || {
        reached.send(()).unwrap();
        // Returns at the latest when the test is over, whatever its end.
        let _ = resumed.lock().unwrap().recv();
    })
    .unwrap();
    let shared = Arc::clone(&db);
    let making = tokio::spawn(async move { shared.session().fork("f").await });
    tokio::task::spawn_blocking(move || at_seam.recv_timeout(Duration::from_secs(60))).await??;

    assert_eq!(clean_up(&db).await?, 0, "cleaned up under a fork");
    drop(resume);
    let fork = making.await??;
    fail::remove(SEAM);
    assert_eq!(people(&fork).await?, SEEDED);

    // The hold ends with the creation, and the pins take over.
    assert!(clean_up(&db).await? > 0, "nothing was cleaned up");
    assert_eq!(people(&fork).await?, SEEDED);
    drop(fork);
    db.drop_fork("f").await?;
    check_no_refs(dir.path())?;
    db.shutdown_in_place().await?;
    Ok(())
}
