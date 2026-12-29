// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A crash between or inside the repairs of a writable open.
//!
//! The next open finishes them, whichever were done, and the one after it has
//! nothing left to do. The stores and what is expected of them are those of
//! `repairs_at_open`.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     --run-ignored all -E 'test(repairs_at_open_resilience)'

// Rust guideline compliant

#![cfg(all(unix, feature = "failpoints"))]

use std::path::Path;

use anyhow::Result;
use uni_db::{Session, Uni};

use super::repairs_at_open::{
    close_as_before, create_searchable, declare_searchable, open, published, settled,
    take_out_of_postings, vids, with_stale_rows, wrong_searches,
};
use crate::crash_harness;

const ENTRY: &str = "storage::repairs_at_open_resilience::repair_abort_child";

/// Child: open the damaged store and abort at the failpoint that the scenario
/// names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "child-process entry point; driven by run_child"]
async fn repair_abort_child() {
    let Some((seam, path)) = crash_harness::child_env() else {
        return;
    };
    crash_harness::abort_at(&seam);
    // Not reached if the open gets to the failpoint: the parent asserts that the
    // child was aborted.
    let opened = open(&path).await;
    drop(opened);
}

/// A store with the damage of every repair: stale rows under `Old`, postings of
/// `D` without two vertices, and no table of `X_staging`.
async fn damaged_in_every_way(path: &Path) -> Result<Uni> {
    let db = settled(path, &[11, 12, 13]).await?;
    db.shutdown().await?;
    let db = with_stale_rows(path).await?;
    let session = db.session();
    declare_searchable(&db, "X_staging").await?;
    create_searchable(&session, "X_staging", &[21, 22]).await?;
    db.flush().await?;
    drop(session.fork("f").await?);
    take_out_of_postings(&db, &vids(&session, &[11, 13]).await?).await?;
    db.storage()
        .head_backend()
        .drop_table("vertices_X_staging")
        .await?;
    Ok(db)
}

async fn wrong_answers(session: &Session, of: &str) -> Result<Vec<String>> {
    let mut wrong = Vec::new();
    for (label, want) in [
        ("Old", &[2, 4, 5][..]),
        ("New", &[1, 4][..]),
        ("D", &[11, 12, 13][..]),
        ("X_staging", &[21, 22][..]),
    ] {
        wrong.extend(wrong_searches(session, &format!("{of}, {label}"), label, want).await?);
    }
    Ok(wrong)
}

async fn assert_mended_after_a_crash_at(seam: &str) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = damaged_in_every_way(dir.path()).await?;
    close_as_before(db, dir.path()).await?;

    crash_harness::run_child_async(ENTRY, seam, dir.path()).await;

    let db = open(dir.path()).await?;
    let wrong = wrong_answers(&db.session(), seam).await?;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    db.shutdown().await?;
    let before = published(dir.path())?;
    let db = open(dir.path()).await?;
    assert_eq!(published(dir.path())?, before, "{seam}: mended twice");
    db.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_before_the_refilled_rows_are_published() -> Result<()> {
    assert_mended_after_a_crash_at("storage::refill-before-publish").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_before_the_indexes_of_a_refilled_label() -> Result<()> {
    assert_mended_after_a_crash_at("storage::refill-before-indexes").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_the_refill() -> Result<()> {
    assert_mended_after_a_crash_at("storage::repair-after-staging").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_the_left_labels() -> Result<()> {
    assert_mended_after_a_crash_at("storage::repair-after-left-labels").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_before_the_postings_are_published() -> Result<()> {
    assert_mended_after_a_crash_at("storage::repair-after-postings").await
}
