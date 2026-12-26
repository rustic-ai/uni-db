// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A store is the same store by whichever path it is opened.
//!
//! The path used to go into the files of a fork as the user wrote it. Opened by
//! another spelling (a symbolic link, a relative path, `file://`), cleanup did
//! not see that the fork reads files of primary, and deleted them.
//!
//! Relative paths need a working directory, which belongs to the process, so
//! each test runs in a child.

// Rust guideline compliant

#![cfg(unix)]

use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};

use super::fork_point_pins::{check_forks, clean_up, fork_twice, open, people, seed};
use crate::child_run::{ChildEnd, is_child, run_in_child};

fn in_child(test: &str) {
    let name = format!("fork::fork_path_spelling::{test}");
    let end = run_in_child(&name, Duration::from_secs(300), 32_768);
    assert!(matches!(end, ChildEnd::Passed), "{end:?}");
}

/// Ways to write the store `real/db` in `root`, which is the working directory
/// and has a link `link` to `real`.
fn spelled(root: &str, how: &str) -> String {
    let real = format!("{root}/real/db");
    match how {
        "absolute" => real,
        "slash" => format!("{real}/"),
        "link" => format!("{root}/link/db"),
        "relative" => "real/db".to_string(),
        "dot relative" => "./real/db".to_string(),
        "double slash" => format!("{root}//real/db"),
        "dot" => format!("{root}/./real/db"),
        "dot dot" => format!("{root}/real/../real/db"),
        "file" => format!("file://{real}"),
        "file link" => format!("file://{root}/link/db"),
        "file localhost" => format!("file://localhost{real}"),
        "file slash" => format!("file://{real}/"),
        other => unreachable!("no spelling {other}"),
    }
}

/// Makes forks by the spelling `made`, and cleans up and reads by `used`.
async fn forks_survive(made: &str, used: &str) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    std::fs::create_dir_all(root.join("real/db"))?;
    std::os::unix::fs::symlink(root.join("real"), root.join("link"))?;
    std::env::set_current_dir(&root)?;
    let root = root.to_str().unwrap();

    let db = open(&spelled(root, made)).await?;
    assert_eq!(db.uri(), spelled(root, made), "the address as it was given");
    seed(&db).await?;
    fork_twice(&db).await?;
    check_forks(&db).await.context("before the cleanup")?;
    db.shutdown().await?;

    let db = open(&spelled(root, used)).await?;
    assert_eq!(db.uri(), spelled(root, used), "the address as it was given");
    assert!(clean_up(&db).await? > 0, "nothing was cleaned up");
    assert_eq!(people(&db.session()).await?.0, 150);
    check_forks(&db).await?;
    db.drop_fork_cascade("f").await?;
    db.shutdown().await?;
    std::env::set_current_dir("/")?;
    Ok(())
}

#[tokio::test]
async fn forks_survive_every_change_of_spelling() -> Result<()> {
    if !is_child() {
        in_child("forks_survive_every_change_of_spelling");
        return Ok(());
    }
    let to = [
        "absolute",
        "link",
        "relative",
        "dot relative",
        "file",
        "file link",
        "slash",
        "double slash",
        "dot",
        "dot dot",
        "file localhost",
        "file slash",
    ];
    let from = ["link", "relative", "file", "slash", "dot dot"];
    let same = ["relative", "link", "file"];
    let pairs = (to.iter().map(|used| ("absolute", *used)))
        .chain(from.iter().map(|made| (*made, "absolute")))
        .chain(same.iter().map(|both| (*both, *both)));
    let mut lost = Vec::new();
    for (made, used) in pairs {
        if let Err(e) = forks_survive(made, used).await {
            lost.push(format!("{made} -> {used}: {e:#}"));
        }
    }
    assert!(lost.is_empty(), "{}", lost.join("\n"));
    Ok(())
}

/// A store opened by a relative path stays where it was opened.
#[tokio::test]
async fn a_change_of_the_working_directory_moves_no_store() -> Result<()> {
    if !is_child() {
        in_child("a_change_of_the_working_directory_moves_no_store");
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    std::fs::create_dir(dir.path().join("elsewhere"))?;
    std::env::set_current_dir(dir.path())?;
    let db = open("db").await?;
    seed(&db).await?;
    fork_twice(&db).await?;
    std::env::set_current_dir(dir.path().join("elsewhere"))?;
    assert!(clean_up(&db).await? > 0, "nothing was cleaned up");
    assert_eq!(people(&db.session()).await?.0, 150);
    check_forks(&db).await?;
    db.shutdown().await?;
    std::env::set_current_dir("/")?;
    let left = Path::new(dir.path()).join("elsewhere");
    assert_eq!(std::fs::read_dir(left)?.count(), 0, "written elsewhere");
    Ok(())
}
