// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A bulk load whose insert or flush failed is refused as a whole.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_db::{DataType, Uni, UniError, Value};

use super::{scalar, write};

fn props(k: i64) -> HashMap<String, Value> {
    HashMap::from([("k".to_string(), Value::Int(k))])
}

/// A load whose flush failed is not committed in part: either the
/// commit is refused, or every table holds the same rows.
#[cfg(unix)]
#[tokio::test]
async fn failed_bulk_flush_is_not_half_committed() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir()?;
    let db = Uni::open(dir.path().to_str().expect("utf-8 path"))
        .build()
        .await?;
    db.schema()
        .label("P")
        .property("k", DataType::Int64)
        .apply()
        .await?;
    write(&db, &["CREATE (:P {k: 0})"]).await?;
    db.flush().await?;
    // The data directory of the main vertices table.
    let main = uni_store::backend::table_names::main_vertex_table_name();
    let data = walk(dir.path())
        .into_iter()
        .find(|p| p.ends_with(format!("{main}.lance/data")))
        .ok_or_else(|| anyhow::anyhow!("no data directory for {main}"))?;

    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().batch_size(4).build()?;
    bulk.insert_vertices("P", (1..3).map(props).collect::<Vec<_>>())
        .await?;
    let original = std::fs::metadata(&data)?.permissions();
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o555))?;
    let failed = bulk
        .insert_vertices("P", (3..7).map(props).collect::<Vec<_>>())
        .await;
    std::fs::set_permissions(&data, original)?;
    let failed = failed.expect_err("precondition: the flush must fail");
    eprintln!("flush: {failed:#}");
    let committed = bulk.commit().await.map(|stats| stats.vertices_inserted);
    let refused = committed.as_ref().err().and_then(|e| e.downcast_ref());
    let by_label = scalar(&db, "MATCH (n:P) RETURN count(n)").await?;
    let all = scalar(&db, "MATCH (n) RETURN count(n)").await?;
    let backend = db.storage();
    let backend = backend.backend();
    let label_rows = backend
        .count_rows(
            &uni_store::backend::table_names::vertex_table_name("P"),
            None,
        )
        .await?;
    let main_rows = backend.count_rows(main, None).await?;
    assert_eq!(
        (by_label, all, label_rows, main_rows),
        (Value::Int(1), Value::Int(1), 1, 1),
        "(MATCH (n:P), MATCH (n), label table rows, main table rows)"
    );
    assert!(
        matches!(refused, Some(UniError::BulkLoadFailed { .. })),
        "{committed:?}"
    );
    Ok(())
}

fn walk(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                out.push(path.clone());
                stack.push(path);
            }
        }
    }
    out
}

async fn label_p(db: &Uni) -> Result<()> {
    db.schema()
        .label("P")
        .property("k", DataType::Int64)
        .apply()
        .await?;
    Ok(())
}

/// `(MATCH (n:P), MATCH (n))` counts: they differ when a load landed in one
/// vertex table of two.
async fn counts(db: &Uni) -> Result<(Value, Value)> {
    Ok((
        scalar(db, "MATCH (n:P) RETURN count(n)").await?,
        scalar(db, "MATCH (n) RETURN count(n)").await?,
    ))
}

/// One bad row fails its batch, which the appender had taken: the rows around
/// it are gone, so the load is refused rather than committed without them.
#[tokio::test]
async fn an_appender_that_lost_a_batch_refuses_the_load() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    label_p(&db).await?;
    let tx = db.session().tx().await?;
    let mut appender = tx.appender("P").batch_size(4).build()?;
    for k in 0..7 {
        appender.append(props(k)).await?;
    }
    // `k` is NOT NULL: this row fails the batch of 4 it completes.
    let bad = appender.append(HashMap::new()).await;
    let bad = bad.expect_err("precondition: the batch is refused");
    assert!(bad.to_string().contains("NOT NULL"), "{bad}");
    let next = appender.append(props(8)).await;
    let finished = appender.finish().await.map(|s| s.vertices_inserted);
    tx.commit().await?;
    let stored = counts(&db).await?;
    assert!(
        matches!(&next, Err(UniError::BulkLoadFailed { reason, .. }) if reason.contains("NOT NULL")),
        "append after the failure: {next:?}"
    );
    assert!(
        matches!(&finished, Err(UniError::BulkLoadFailed { reason, .. }) if reason.contains("NOT NULL")),
        "finish after the failure: {finished:?}; stored {stored:?} of 9 rows"
    );
    assert_eq!(stored, (Value::Int(0), Value::Int(0)));
    Ok(())
}

/// A call refused before it took effect leaves the load as it was: its rows
/// can be corrected and sent again, unique keys included.
#[tokio::test]
async fn a_refused_call_can_be_corrected_and_retried() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    label_p(&db).await?;
    write(&db, &["CREATE CONSTRAINT u ON (p:P) ASSERT p.k IS UNIQUE"]).await?;
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_vertices("P", vec![props(1)]).await?;
    for bad in [HashMap::new(), props(1)] {
        bulk.insert_vertices("P", vec![props(2), bad])
            .await
            .expect_err("precondition: one bad row");
    }
    bulk.insert_vertices("P", vec![props(2), props(3)]).await?;
    bulk.commit().await?;
    tx.commit().await?;
    assert_eq!(counts(&db).await?, (Value::Int(3), Value::Int(3)));
    Ok(())
}

/// An insert or append whose future is dropped part way leaves either none of
/// its rows in the load, or a load that refuses to commit.
#[tokio::test]
async fn a_bulk_call_dropped_part_way_is_not_half_committed() -> Result<()> {
    let mut wrong = Vec::new();
    for kind in ["insert", "append"] {
        for polls in 1.. {
            let dir = tempfile::tempdir()?;
            let db = Uni::open(dir.path().to_str().expect("utf-8 path"))
                .build()
                .await?;
            label_p(&db).await?;
            let tx = db.session().tx().await?;
            let finished;
            let all;
            if kind == "insert" {
                let mut bulk = tx.bulk_writer().batch_size(4).build()?;
                bulk.insert_vertices("P", vec![props(0)]).await?;
                let rows: Vec<_> = (1..4).map(props).collect();
                let done = poll_times(bulk.insert_vertices("P", rows), polls).await?;
                let committed = bulk.commit().await;
                finished = done;
                // None of the call's rows, or all of them.
                all = match committed {
                    Ok(_) if done => vec![4],
                    Ok(_) => vec![1, 4],
                    Err(_) => vec![0],
                };
            } else {
                let mut appender = tx.appender("P").batch_size(4).build()?;
                for k in 0..3 {
                    appender.append(props(k)).await?;
                }
                let done = poll_times(appender.append(props(3)), polls).await?;
                let committed = appender.finish().await;
                finished = done;
                // An appender keeps what it buffered or refuses the load.
                all = if committed.is_ok() { vec![4] } else { vec![0] };
            }
            tx.commit().await?;
            let stored = counts(&db).await?;
            if stored.0 != stored.1 || !all.iter().any(|n| stored.0 == Value::Int(*n)) {
                wrong.push(format!(
                    "{kind} dropped after {polls} polls: (P, all) = {stored:?}, want {all:?}"
                ));
            }
            if finished {
                break;
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Poll `future` at most `polls` times, then drop it; whether it finished.
async fn poll_times<T, E: Into<anyhow::Error>>(
    future: impl Future<Output = std::result::Result<T, E>>,
    polls: usize,
) -> Result<bool> {
    let mut future = Box::pin(future);
    for _ in 0..polls {
        if let std::task::Poll::Ready(done) = futures::poll!(&mut future) {
            done.map_err(Into::into)?;
            return Ok(true);
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    Ok(false)
}
