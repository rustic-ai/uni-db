// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! E1 verification: Lance compaction honors branch references.
//!
//! Spec §10 invariant: "Primary compaction doesn't break forks
//! (retention honors branch references)." This is the single most
//! important guarantee in the storage substrate; if it fails,
//! Phase 1 stops.
//!
//! Method: write rows on primary, branch off, write more rows on
//! primary, force `cleanup_old_versions` with a zero-duration
//! threshold (i.e. delete every reclaimable version), then read
//! through the branch and assert the original rows are still there.

// Rust guideline compliant

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator, UInt64Array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::{WriteMode, WriteParams};
use tempfile::TempDir;
use uni_store::backend::lance_branch;

fn schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

fn batch(ids: Vec<u64>, vs: Vec<i64>) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(UInt64Array::from(ids)),
            Arc::new(Int64Array::from(vs)),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn cleanup_old_versions_does_not_delete_branch_referenced_fragments() {
    let dir = TempDir::new().unwrap();
    let uri = format!("{}/ds.lance", dir.path().display());

    // V1: 1000 rows, batched into a single row group.
    let mut ids = Vec::with_capacity(1000);
    let mut vs = Vec::with_capacity(1000);
    for i in 0..1000u64 {
        ids.push(i);
        vs.push(i as i64);
    }
    let reader = RecordBatchIterator::new(vec![Ok(batch(ids, vs))].into_iter(), schema());
    Dataset::write(reader, &uri, None).await.unwrap();

    // Branch off V1.
    let v1 = lance_branch::current_version(&uri).await.unwrap();
    lance_branch::create_branch(&uri, "snap_v1", v1)
        .await
        .unwrap();

    // V2: append 1000 more rows on primary (post-fork writes).
    let mut ids = Vec::with_capacity(1000);
    let mut vs = Vec::with_capacity(1000);
    for i in 1000..2000u64 {
        ids.push(i);
        vs.push(i as i64);
    }
    let reader = RecordBatchIterator::new(vec![Ok(batch(ids, vs))].into_iter(), schema());
    let mut primary = Dataset::open(&uri).await.unwrap();
    primary.append(reader, None).await.unwrap();

    // V3: append another 1000.
    let mut ids = Vec::with_capacity(1000);
    let mut vs = Vec::with_capacity(1000);
    for i in 2000..3000u64 {
        ids.push(i);
        vs.push(i as i64);
    }
    let reader = RecordBatchIterator::new(vec![Ok(batch(ids, vs))].into_iter(), schema());
    let mut primary = Dataset::open(&uri).await.unwrap();
    primary.append(reader, None).await.unwrap();

    // Aggressive cleanup: zero-duration threshold reclaims every
    // version that *isn't* protected by a branch or tag.
    let primary = Dataset::open(&uri).await.unwrap();
    primary
        // As compaction does: the pin of the branch is a tag on an old version.
        .cleanup_old_versions(chrono::TimeDelta::zero(), None, Some(false))
        .await
        .expect("cleanup_old_versions");

    // Branch reads must still see the original 1000 rows.
    let branched = lance_branch::open_branch(&uri, "snap_v1").await.unwrap();
    let branch_count = branched.count_rows(None).await.unwrap();
    assert_eq!(
        branch_count, 1000,
        "post-cleanup: branch must still see fork-point rows; \
         retention is not honoring branch references — Phase 1 STOP"
    );

    // Primary still sees all 3000 rows.
    let primary = Dataset::open(&uri).await.unwrap();
    let primary_count = primary.count_rows(None).await.unwrap();
    assert_eq!(primary_count, 3000);
}

#[tokio::test]
async fn cleanup_then_branch_drop_recovers_disk() {
    // Sanity: after dropping the branch and running cleanup again,
    // the dataset's footprint shrinks (or at least the branch's
    // exclusive fragments become reclaimable). Phase 1 doesn't
    // measure exact byte counts; this test just confirms drop +
    // cleanup don't crash.
    let dir = TempDir::new().unwrap();
    let uri = format!("{}/ds.lance", dir.path().display());

    let reader = RecordBatchIterator::new(
        vec![Ok(batch(vec![1, 2, 3], vec![10, 20, 30]))].into_iter(),
        schema(),
    );
    Dataset::write(reader, &uri, None).await.unwrap();

    let v1 = lance_branch::current_version(&uri).await.unwrap();
    lance_branch::create_branch(&uri, "ephemeral", v1)
        .await
        .unwrap();

    let reader = RecordBatchIterator::new(
        vec![Ok(batch(vec![4, 5], vec![40, 50]))].into_iter(),
        schema(),
    );
    let mut primary = Dataset::open(&uri).await.unwrap();
    primary.append(reader, None).await.unwrap();

    // Drop the branch.
    lance_branch::delete_branch(&uri, "ephemeral")
        .await
        .unwrap();

    // Cleanup; primary still readable. It would refuse a tagged old version,
    // so it also proves that the pin went with the branch.
    let primary = Dataset::open(&uri).await.unwrap();
    primary
        .cleanup_old_versions(chrono::TimeDelta::zero(), None, None)
        .await
        .expect("cleanup_old_versions");
    let primary = Dataset::open(&uri).await.unwrap();
    assert_eq!(primary.count_rows(None).await.unwrap(), 5);
}

/// Three rows at the version returned.
async fn three_rows(uri: &str) -> u64 {
    let rows = vec![Ok(batch(vec![1, 2, 3], vec![10, 20, 30]))];
    let reader = RecordBatchIterator::new(rows.into_iter(), schema());
    Dataset::write(reader, uri, None).await.unwrap();
    lance_branch::current_version(uri).await.unwrap()
}

/// The sum of `v` on `branch`, which has to be read from the files.
async fn sum_on_branch(uri: &str, branch: &str) -> anyhow::Result<i64> {
    let dataset = lance_branch::open_branch(uri, branch).await?;
    let batches: Vec<RecordBatch> = dataset
        .scan()
        .try_into_stream()
        .await?
        .try_collect()
        .await?;
    let mut sum = 0;
    for batch in &batches {
        let column = batch["v"].as_any().downcast_ref::<Int64Array>().unwrap();
        sum += column.values().iter().sum::<i64>();
    }
    Ok(sum)
}

/// Lance makes a branch in two steps: the copy of the version, and then the
/// record of the branch. Between them nothing but the pin tells a cleanup that
/// the version is needed.
#[tokio::test]
async fn a_pin_keeps_the_version_of_a_branch_that_is_not_recorded_yet() {
    for pinned in [true, false] {
        let dir = TempDir::new().unwrap();
        let uri = format!("{}/ds.lance", dir.path().display());
        let v1 = three_rows(&uri).await;
        lance_branch::create_branch(&uri, "b", v1).await.unwrap();
        assert_eq!(sum_on_branch(&uri, "b").await.unwrap(), 60);

        let refs = dir.path().join("ds.lance/_refs");
        let record = refs.join("branches/b.json");
        let hidden = dir.path().join("b.json");
        std::fs::rename(&record, &hidden).unwrap();
        if !pinned {
            std::fs::remove_file(refs.join("tags/b.json")).unwrap();
        }

        // Main no longer reads the files of the first version.
        let rows = vec![Ok(batch(vec![4], vec![40]))];
        let overwrite = WriteParams {
            mode: WriteMode::Overwrite,
            ..Default::default()
        };
        let reader = RecordBatchIterator::new(rows.into_iter(), schema());
        let main = Dataset::write(reader, &uri, Some(overwrite)).await.unwrap();
        main.cleanup_old_versions(chrono::TimeDelta::zero(), None, Some(false))
            .await
            .unwrap();

        std::fs::rename(&hidden, &record).unwrap();
        let read = sum_on_branch(&uri, "b").await;
        if pinned {
            assert_eq!(read.unwrap(), 60);
        } else {
            assert!(read.is_err(), "the cleanup deleted nothing: {read:?}");
        }
    }
}

/// Recovery makes a branch again whose pin a crash left behind.
#[tokio::test]
async fn a_branch_is_made_again_over_its_own_pin_only() {
    let dir = TempDir::new().unwrap();
    let uri = format!("{}/ds.lance", dir.path().display());
    let v1 = three_rows(&uri).await;
    let rows = vec![Ok(batch(vec![4], vec![40]))];
    let reader = RecordBatchIterator::new(rows.into_iter(), schema());
    let mut main = Dataset::open(&uri).await.unwrap();
    main.append(reader, None).await.unwrap();
    let v2 = main.version().version;
    let refs = dir.path().join("ds.lance/_refs");
    let tag_file = refs.join("tags/b.json");

    // As a crash after the pin leaves it.
    main.tags().create("b", v1).await.unwrap();
    lance_branch::create_branch(&uri, "b", v1).await.unwrap();
    assert_eq!(sum_on_branch(&uri, "b").await.unwrap(), 60);
    lance_branch::delete_branch(&uri, "b").await.unwrap();
    assert!(!tag_file.exists(), "the pin outlived its branch");

    // As a crash before the pin went leaves it. Deleting again finishes that.
    main.tags().create("b", v1).await.unwrap();
    lance_branch::delete_branch(&uri, "b").await.unwrap();
    assert!(!tag_file.exists(), "the pin outlived its branch");

    // A pin at another version is not the pin of this branch.
    main.tags().create("b", v1).await.unwrap();
    let refused = lance_branch::create_branch(&uri, "b", v2).await;
    assert!(refused.is_err(), "a branch was made that its pin misses");
    assert!(!refs.join("branches/b.json").exists());
}
