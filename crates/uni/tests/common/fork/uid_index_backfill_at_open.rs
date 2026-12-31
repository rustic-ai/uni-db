// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A writable primary open registers in the `UidIndex` every stored vertex
//! the index lacks, once.
//!
//! The bulk writer used not to register its rows in the label's `UidIndex`.
//! Fork promote finds a primary vertex by its content UID through that index
//! (`batch_resolve_primary_vids`), and a bulk-loaded row is not in L0 for its
//! content-scan fallback to find, so promote took every such vertex for absent
//! and inserted a duplicate. The bulk writer registers its rows now, but a
//! store loaded before that still lacks them.
//!
//! The pre-fix store is reproduced exactly: a bulk load whose label had no
//! `UidIndex` dataset before it, after which the dataset is removed together
//! with its entry in the latest manifest, and the manifest's writer features
//! are those of a binary without the fix.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(uid_index_backfill_at_open)'

// Rust guideline compliant

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow};
use uni_db::api::fork_diff::PromotePattern;
use uni_db::{DataType, IndexType, ScalarType, Uni, UniConfig, Value};

/// What a store of a binary that did not register the rows of a bulk load lacks:
/// the feature of a binary that does, and the mark of the finished pass.
const BEFORE_REGISTRATION: [&str; 2] = ["bulk_uid_index", "stored_uids_registered"];

fn config() -> UniConfig {
    UniConfig {
        disable_fork_sweeper: true,
        ..Default::default()
    }
}

pub(super) async fn open(path: &Path) -> Result<Uni> {
    Ok(Uni::open(path.to_str().context("utf-8 path")?)
        .config(config())
        .build()
        .await?)
}

fn doc(title: &str) -> HashMap<String, Value> {
    HashMap::from([("title".to_string(), Value::String(title.to_string()))])
}

/// The directory of primary named `name` under `root`, searched depth-first.
///
/// A fork keeps its own `manifests` under `catalog/forks/{id}`. The order of a
/// directory's entries differs by file system, so without skipping `forks` the
/// search found primary's on some machines and the fork's on others.
fn find_dir(root: &Path, name: &str) -> Option<PathBuf> {
    for entry in std::fs::read_dir(root).ok()?.flatten() {
        let path = entry.path();
        if path.is_dir() && path.file_name().is_none_or(|n| n != "forks") {
            if path.file_name().is_some_and(|n| n == name) {
                return Some(path);
            }
            if let Some(found) = find_dir(&path, name) {
                return Some(found);
            }
        }
    }
    None
}

/// The latest manifest's path and body.
pub(super) fn latest_manifest(path: &Path) -> Result<(PathBuf, serde_json::Value)> {
    let catalog = find_dir(path, "manifests")
        .ok_or_else(|| anyhow!("no manifests"))?
        .parent()
        .ok_or_else(|| anyhow!("manifests has no parent"))?
        .to_path_buf();
    let latest = std::fs::read_to_string(catalog.join("latest"))?;
    let manifest_path = catalog
        .join("manifests")
        .join(format!("{}.json", latest.trim()));
    let body = serde_json::from_str(&std::fs::read_to_string(&manifest_path)?)?;
    Ok((manifest_path, body))
}

/// Whether the latest manifest records that the stored vertices are registered.
fn latest_manifest_records_the_pass(path: &Path) -> Result<bool> {
    Ok(latest_manifest(path)?
        .1
        .get("writer_features")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|f| {
            f.iter()
                .any(|v| v.as_str() == Some("stored_uids_registered"))
        }))
}

/// Turns the store at `path` into one the pre-fix binary would have left:
/// no `Doc` UID index, and a latest manifest without the writer features
/// `without` or a read-cut entry for the index.
pub(super) fn strip_to_pre_fix(path: &Path, without: &[&str]) -> Result<()> {
    let uid_root = find_dir(path, "uni_id_to_vid").ok_or_else(|| anyhow!("no UID indexes"))?;
    let doc_index = uid_root.join("Doc");
    anyhow::ensure!(doc_index.is_dir(), "premise: the bulk load registered Doc");
    std::fs::remove_dir_all(&doc_index)?;

    let (manifest_path, mut manifest) = latest_manifest(path)?;
    if let Some(tables) = manifest
        .get_mut("tables")
        .and_then(serde_json::Value::as_object_mut)
    {
        tables.retain(|name, _| !name.contains("uni_id_to_vid/Doc"));
    }
    if let Some(features) = manifest
        .get_mut("writer_features")
        .and_then(serde_json::Value::as_array_mut)
    {
        features.retain(|f| f.as_str().is_some_and(|f| !without.contains(&f)));
    }
    std::fs::write(&manifest_path, serde_json::to_string_pretty(&manifest)?)?;
    Ok(())
}

/// A fork of a pre-fix bulk-loaded store links a new vertex to a loaded one;
/// promote inserts only the new vertex, also after a second reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uid_index_backfill_at_open_keeps_promote_from_duplicating() -> Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let db = open(dir.path()).await?;
        db.schema()
            .label("Doc")
            .property("title", DataType::String)
            .edge_type("CITES", &["Doc"], &["Doc"])
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        let mut bulk = tx.bulk_writer().build()?;
        bulk.insert_vertices("Doc", vec![doc("a"), doc("c")])
            .await?;
        bulk.commit().await?;
        tx.commit().await?;
        db.flush().await?;
        db.shutdown().await?;
    }
    strip_to_pre_fix(dir.path(), &BEFORE_REGISTRATION)?;
    assert!(!latest_manifest_records_the_pass(dir.path())?, "premise");

    for round in 0..2 {
        let db = open(dir.path()).await?;
        assert!(
            latest_manifest_records_the_pass(dir.path())?,
            "round {round}: the open records the registration, so later opens skip it"
        );
        let fork_name = format!("f{round}");
        {
            let fork = db.session().fork(&fork_name).await?;
            let tx = fork.tx().await?;
            tx.execute(&format!(
                "MATCH (a:Doc {{title: 'a'}}) CREATE (a)-[:CITES]->(:Doc {{title: 'b{round}'}})"
            ))
            .await?;
            tx.commit().await?;
        }
        let report = db
            .promote_from_fork(
                &fork_name,
                &[
                    PromotePattern::label("Doc"),
                    PromotePattern::edge_type("CITES"),
                ],
            )
            .await?;
        assert_eq!(
            report.vertices_inserted, 1,
            "round {round}: promote inserted a copy of a bulk-loaded vertex"
        );
        assert_eq!(report.edges_inserted, 1, "round {round}");
        let titles = db
            .session()
            .query("MATCH (d:Doc) RETURN d.title AS t ORDER BY t")
            .await?;
        let titles: Vec<String> = titles
            .rows()
            .iter()
            .map(|r| r.get::<String>("t"))
            .collect::<std::result::Result<_, _>>()?;
        let mut want = vec!["a".to_string(), "c".to_string()];
        want.extend((0..=round).map(|r| format!("b{r}")));
        want.sort();
        assert_eq!(titles, want, "round {round}");
        db.shutdown().await?;
    }
    Ok(())
}

/// Records the one index of `label` in the stored catalog as being built, as a
/// crash in the middle of a rebuild leaves it. The next writable open builds it
/// again and publishes that.
fn leave_index_unbuilt(path: &Path, label: &str) -> Result<()> {
    let catalog = path.join("catalog").join("schema.json");
    let mut schema: serde_json::Value = serde_json::from_slice(&std::fs::read(&catalog)?)?;
    let indexes = schema
        .get_mut("indexes")
        .and_then(serde_json::Value::as_array_mut)
        .context("the catalog has no indexes")?;
    let mut found = 0;
    for index in indexes {
        if index.get("label").and_then(serde_json::Value::as_str) != Some(label) {
            continue;
        }
        let metadata = index
            .get_mut("metadata")
            .context("an index has no metadata")?;
        metadata["status"] = serde_json::Value::from("Building");
        found += 1;
    }
    anyhow::ensure!(found == 1, "premise: {found} indexes of {label}");
    std::fs::write(&catalog, serde_json::to_vec_pretty(&schema)?)?;
    Ok(())
}

/// The open publishes another repair before it registers the vertices.
///
/// A manifest says which binary wrote it, so the one published for the index
/// says that the binary registers what it loads. Up to 7.0.1 that was taken for
/// "the vertices are registered", and they never were: not at this open, nor at
/// a later one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uid_index_backfill_at_open_runs_after_another_repair() -> Result<()> {
    assert_registered_from(&BEFORE_REGISTRATION).await
}

/// A store whose manifest 7.0.1 published before the pass, which then never ran:
/// it has the feature of a binary that registers what it loads, and not the
/// mark that the pass was finished.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uid_index_backfill_at_open_runs_on_a_store_falsely_marked() -> Result<()> {
    assert_registered_from(&["stored_uids_registered"]).await
}

/// After an open of a store without the features `without`, whose other label
/// has an index to build again, promote knows the bulk-loaded vertices.
async fn assert_registered_from(without: &[&str]) -> Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let db = open(dir.path()).await?;
        db.schema()
            .label("Doc")
            .property("title", DataType::String)
            .label("Other")
            .property("k", DataType::Int)
            .index("k", IndexType::Scalar(ScalarType::BTree))
            .edge_type("CITES", &["Doc"], &["Doc"])
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:Other {k: 1})").await?;
        tx.commit().await?;
        db.flush().await?;
        let tx = db.session().tx().await?;
        let mut bulk = tx.bulk_writer().build()?;
        bulk.insert_vertices("Doc", vec![doc("a"), doc("c")])
            .await?;
        bulk.commit().await?;
        tx.commit().await?;
        db.flush().await?;
        db.shutdown().await?;
    }
    strip_to_pre_fix(dir.path(), without)?;
    leave_index_unbuilt(dir.path(), "Other")?;

    let db = open(dir.path()).await?;
    {
        let fork = db.session().fork("f").await?;
        let tx = fork.tx().await?;
        tx.execute("MATCH (a:Doc {title: 'a'}) CREATE (a)-[:CITES]->(:Doc {title: 'b'})")
            .await?;
        tx.commit().await?;
    }
    let report = db
        .promote_from_fork(
            "f",
            &[
                PromotePattern::label("Doc"),
                PromotePattern::edge_type("CITES"),
            ],
        )
        .await?;
    assert_eq!(
        (report.vertices_inserted, report.edges_inserted),
        (1, 1),
        "only the vertex and the edge the fork made are new"
    );
    let docs = db
        .session()
        .query("MATCH (d:Doc) RETURN count(d) AS c")
        .await?;
    assert_eq!(docs.rows()[0].get::<i64>("c")?, 3);
    db.shutdown().await?;
    Ok(())
}
