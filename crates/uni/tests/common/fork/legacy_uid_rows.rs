// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Rows stored with the content UID of 6.x: diff pairs them, and promote finds
//! them instead of inserting them again.
//!
//! 6.x hashed a row's nulls and the columns the engine fills into the UID it
//! stored in `_uid` and registered in the label's `UidIndex`. No query result
//! shows either, so a UID computed from one is never found there. The rows are
//! made here by hand: written by this version, then given the old UID in the
//! table and in the index, under a manifest without the writer feature
//! `content_uids_without_nulls`.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(legacy_uid_rows)'

// Rust guideline compliant

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch, UInt64Array};
use uni_common::core::id::{UniId, Vid};
use uni_db::api::fork_diff::{PromotePattern, PromoteReport};
use uni_db::{DataType, Uni, Value};
use uni_store::backend::table_names::{main_vertex_table_name, vertex_table_name};
use uni_store::backend::types::ScanRequest;
use uni_store::storage::vertex::VertexDataset;

use super::uid_index_backfill_at_open::{open, strip_to_pre_fix};
use crate::bugs::endpoint_conformance_writer_features::latest_manifest;

const FEATURE: &str = "content_uids_without_nulls";

/// Whether the latest manifest says every registered UID is of this version.
fn is_marked(path: &Path) -> Result<bool> {
    Ok(latest_manifest(path)?
        .1
        .get("writer_features")
        .and_then(serde_json::Value::as_array)
        .context("a manifest has writer features")?
        .iter()
        .any(|f| f.as_str() == Some(FEATURE)))
}

async fn run(db: &Uni, statement: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(statement).await?;
    tx.commit().await?;
    Ok(())
}

/// The titles of `label`'s vertices, sorted, each with its vid.
async fn titles(db: &Uni, label: &str) -> Result<Vec<(String, Vid)>> {
    let result = db
        .session()
        .query(&format!(
            "MATCH (n:{label}) RETURN n.title AS t, id(n) AS v ORDER BY t"
        ))
        .await?;
    result
        .rows()
        .iter()
        .map(|r| {
            let vid = u64::try_from(r.get::<i64>("v")?)?;
            Ok((r.get::<String>("t")?, Vid::new(vid)))
        })
        .collect()
}

async fn title_names(db: &Uni, label: &str) -> Result<Vec<String>> {
    Ok(titles(db, label).await?.into_iter().map(|t| t.0).collect())
}

/// Writes `uids` over the `_uid` of the rows of `table` they name.
async fn overwrite_uids(db: &Uni, table: &str, uids: &HashMap<Vid, UniId>) -> Result<()> {
    let storage = db.storage();
    let backend = storage.head_backend();
    let mut rewritten = Vec::new();
    let mut changed = 0;
    for batch in backend.scan(ScanRequest::all(table)).await? {
        let vids = batch
            .column_by_name("_vid")
            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
            .context("_vid")?;
        let at = batch.schema().index_of("_uid")?;
        let stored = batch
            .column(at)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .context("_uid")?;
        let mut values: Vec<Vec<u8>> = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            values.push(match uids.get(&Vid::new(vids.value(row))) {
                Some(uid) => {
                    changed += 1;
                    uid.as_bytes().to_vec()
                }
                None => stored.value(row).to_vec(),
            });
        }
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        columns[at] = Arc::new(FixedSizeBinaryArray::try_from_iter(values.into_iter())?);
        rewritten.push(RecordBatch::try_new(batch.schema(), columns)?);
    }
    anyhow::ensure!(changed == uids.len(), "{table}: {changed} rows changed");
    let schema = rewritten.first().context("a row")?.schema();
    backend
        .replace_table_atomic(table, rewritten, schema)
        .await?;
    Ok(())
}

/// A store as 6.x left it: `Doc` (declared) and `Memo` (undeclared) each hold
/// `a`, stored with a null, and `b`, stored with a generated column, under the
/// UIDs that cover them.
async fn legacy_store(path: &Path) -> Result<Uni> {
    {
        let db = open(path).await?;
        db.schema()
            .label("Doc")
            .property("title", DataType::String)
            .edge_type("CITES", &["Doc"], &["Doc"])
            .apply()
            .await?;
        run(
            &db,
            "CREATE (:Doc {title: 'a'}), (:Doc {title: 'b'}), \
                    (:Memo {title: 'a'}), (:Memo {title: 'b'})",
        )
        .await?;
        db.flush().await?;
        db.shutdown().await?;
    }
    assert!(is_marked(path)?, "a store of this version alone is marked");
    strip_to_pre_fix(path, &[FEATURE])?;

    let db = open(path).await?;
    let storage = db.storage();
    let mut in_main = HashMap::new();
    let mut registered = Vec::new();
    for label in ["Doc", "Memo"] {
        let mut in_label = HashMap::new();
        for (title, vid) in titles(&db, label).await? {
            let content = HashMap::from([("title".to_string(), Value::String(title.clone()))]);
            let mut hashed = content.clone();
            if title == "a" {
                hashed.insert("note".to_string(), Value::Null);
            } else {
                hashed.insert("_gen_lower_title".to_string(), Value::String(title));
            }
            let old = VertexDataset::legacy_vertex_uid(label, None, &hashed);
            in_main.insert(vid, old);
            if label == "Doc" {
                in_label.insert(vid, old);
                storage.insert_vertex_with_uid(label, vid, old).await?;
                let now = VertexDataset::compute_vertex_uid(label, None, &content);
                registered.push((vid, old, now));
            }
        }
        if label == "Doc" {
            overwrite_uids(&db, &vertex_table_name(label), &in_label).await?;
        }
    }
    overwrite_uids(&db, main_vertex_table_name(), &in_main).await?;
    storage.publish_cut().await?;
    for (vid, old, now) in registered {
        assert_eq!(storage.get_vertex_by_uid(&old, "Doc").await?, Some(vid));
        assert_eq!(storage.get_vertex_by_uid(&now, "Doc").await?, None);
    }
    drop(storage);
    db.shutdown().await?;
    assert!(!is_marked(path)?, "publishing does not mark the old rows");
    open(path).await
}

async fn promote(db: &Uni, fork: &str) -> Result<PromoteReport> {
    Ok(db
        .promote_from_fork(
            fork,
            &[
                PromotePattern::label("Doc"),
                PromotePattern::label("Memo"),
                PromotePattern::edge_type("CITES"),
            ],
        )
        .await?)
}

/// The fork adds one vertex per label and an edge from an old row. Only those
/// differ, only those are promoted, and a second promote adds nothing, with
/// the first one's rows flushed or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_uid_rows_are_paired_and_promoted_once() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = legacy_store(dir.path()).await?;
    {
        let fork = db.session().fork("f").await?;
        let tx = fork.tx().await?;
        tx.execute(
            "MATCH (a:Doc {title: 'a'}), (b:Doc {title: 'b'}) \
             CREATE (a)-[:CITES]->(b), (b)-[:CITES]->(:Doc {title: 'c'}), (:Memo {title: 'c'})",
        )
        .await?;
        tx.commit().await?;
    }

    let diff = db.diff_fork_primary("f").await?;
    let sizes = (
        diff.vertices.added.len() + diff.vertices.deleted.len(),
        diff.vertices.changed.len(),
        diff.edges.added.len() + diff.edges.deleted.len(),
        diff.edges.changed.len(),
    );
    assert_eq!(sizes, (2, 0, 2, 0), "{diff:?}");

    for (round, inserted) in [
        ("first", (2, 2)),
        ("unflushed", (0, 0)),
        ("flushed", (0, 0)),
    ] {
        if round == "flushed" {
            db.flush().await?;
            db.shutdown().await?;
            assert!(
                !is_marked(dir.path())?,
                "a flush does not mark the old rows"
            );
            db = open(dir.path()).await?;
        }
        let report = promote(&db, "f").await?;
        assert_eq!(
            (report.vertices_inserted, report.edges_inserted),
            inserted,
            "{round}: {report:?}"
        );
        assert_eq!(report.edges_skipped_no_endpoint, 0, "{round}: {report:?}");
        for label in ["Doc", "Memo"] {
            assert_eq!(
                title_names(&db, label).await?,
                ["a", "b", "c"],
                "{round}: {label}"
            );
        }
    }
    db.shutdown().await?;
    Ok(())
}
