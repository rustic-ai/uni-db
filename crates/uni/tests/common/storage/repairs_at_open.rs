// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A writable open mends what earlier releases left wrong in a store.
//!
//! - A vertex that left a declared label, with a property written in the same
//!   flush window, kept a live row in the label's table.
//! - A write on a fork took entries out of the inverted and sparse postings,
//!   which primary shares with its forks.
//! - An open deleted the table of a label named `staging`, or like another
//!   table with `_staging` after it, as the leftover of a replacement.
//!
//! No engine makes such stores any more, so the tests make the damage with the
//! engine's own storage calls, on the store it wrote: they delete the tombstone
//! that was not written, take the entries out of the postings, and drop the
//! table. The writer features of every manifest are then reduced to those of
//! the last release without the repairs.
//!
//! Every expected answer follows from the statements that wrote the store.

// Rust guideline compliant

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use uni_common::core::schema::{IndexDefinition, InvertedIndexConfig};
use uni_db::api::schema::{IndexType, ScalarType, VectorAlgo, VectorIndexCfg, VectorMetric};
use uni_db::{DataType, Session, Uni, UniConfig, Value, Vid};
use uni_store::backend::{FilterExpr, Scalar, StorageBackend};

/// The writer features of the last release without the repairs. It lacks
/// `stored_uids_registered`, `left_labels_retired` and `postings_rebuilt`.
const FEATURES_BEFORE: [&str; 4] = [
    "endpoint_enforcement",
    "bulk_uid_index",
    "not_null_declarations_recorded",
    "content_uids_without_nulls",
];

/// Nothing is flushed or compacted unless a test asks for it.
fn config() -> UniConfig {
    let mut config = UniConfig {
        auto_flush_threshold: usize::MAX,
        auto_flush_interval: None,
        disable_fork_sweeper: true,
        disable_fork_index_builder: true,
        ..Default::default()
    };
    config.compaction.enabled = false;
    config
}

pub(super) async fn open(path: &Path) -> Result<Uni> {
    Ok(Uni::open(path.to_str().context("utf-8 path")?)
        .config(config())
        .build()
        .await?)
}

async fn run(session: &Session, statement: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(statement).await?;
    tx.commit().await?;
    Ok(())
}

/// The column `id` of `query`, in ascending order.
async fn ids(session: &Session, query: &str) -> Result<Vec<i64>> {
    let result = session.query(query).await?;
    let mut ids = Vec::new();
    for row in result.rows() {
        ids.push(row.get::<i64>("id")?);
    }
    ids.sort_unstable();
    Ok(ids)
}

/// Reduces the writer features of every manifest under `dir`, of primary and of
/// forks, to [`FEATURES_BEFORE`]. Returns how many manifests there are.
fn as_written_before(dir: &Path) -> Result<usize> {
    let mut manifests = 0;
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
            manifests += as_written_before(&path)?;
            continue;
        }
        let of_a_manifest = path
            .parent()
            .and_then(Path::file_name)
            .is_some_and(|name| name == "manifests");
        if !of_a_manifest || path.extension().is_none_or(|e| e != "json") {
            continue;
        }
        let mut manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(&path)?)?;
        let features = manifest
            .get_mut("writer_features")
            .and_then(serde_json::Value::as_array_mut)
            .with_context(|| format!("{}: no writer features", path.display()))?;
        features.retain(|f| f.as_str().is_some_and(|f| FEATURES_BEFORE.contains(&f)));
        std::fs::write(&path, serde_json::to_vec_pretty(&manifest)?)?;
        manifests += 1;
    }
    Ok(manifests)
}

/// Closes `db` and makes its store one of the release before.
pub(super) async fn close_as_before(db: Uni, path: &Path) -> Result<()> {
    db.shutdown().await?;
    ensure!(as_written_before(path)? > 0, "premise: no manifest");
    Ok(())
}

/// The id of the manifest primary publishes.
pub(super) fn published(path: &Path) -> Result<String> {
    Ok(std::fs::read_to_string(
        path.join("storage/catalog/latest"),
    )?)
}

/// The searches of `label` that must find the same vertices as its scan; each
/// matches every vertex [`create_searchable`] makes.
fn searches(label: &str) -> [(&'static str, String); 7] {
    [
        ("scan", format!("MATCH (n:{label}) RETURN n.id AS id")),
        (
            "btree",
            format!("MATCH (n:{label}) WHERE n.k = 10 RETURN n.id AS id"),
        ),
        (
            "btree, range",
            format!("MATCH (n:{label}) WHERE n.k > 9 RETURN n.id AS id"),
        ),
        (
            "inverted",
            format!(
                "MATCH (n:{label}) WHERE any(t IN n.tags WHERE t IN ['a']) \
                 RETURN n.id AS id"
            ),
        ),
        (
            "full-text",
            format!(
                "CALL uni.fts.query('{label}', 'body', 'apple', 20) YIELD node \
                 RETURN node.id AS id"
            ),
        ),
        (
            "vector",
            format!(
                "CALL uni.vector.query('{label}', 'emb', [1.0, 0.0], 20) YIELD node \
                 RETURN node.id AS id"
            ),
        ),
        (
            "sparse",
            format!(
                "CALL uni.sparse.query('{label}', 'sp', {{indices: [1], values: [1.0]}}, \
                 20, null, null, {{}}) YIELD node RETURN node.id AS id"
            ),
        ),
    ]
}

/// Declares `label` with an index of every kind.
pub(super) async fn declare_searchable(db: &Uni, label: &str) -> Result<()> {
    db.schema()
        .label(label)
        .property("id", DataType::Int)
        .property_nullable("v", DataType::Int)
        .property_nullable("k", DataType::Int)
        .property_nullable("body", DataType::String)
        .property_nullable("tags", DataType::List(Box::new(DataType::String)))
        .property_nullable("emb", DataType::Vector { dimensions: 2 })
        .property_nullable("sp", DataType::SparseVector { dimensions: 16 })
        .index("k", IndexType::Scalar(ScalarType::BTree))
        .index("body", IndexType::FullText)
        .index(
            "tags",
            IndexType::Inverted(InvertedIndexConfig {
                name: format!("{label}_tags"),
                label: label.to_owned(),
                property: "tags".to_owned(),
                normalize: true,
                max_terms_per_doc: 100,
                metadata: Default::default(),
            }),
        )
        .index(
            "emb",
            IndexType::Vector(VectorIndexCfg {
                algorithm: VectorAlgo::Flat,
                metric: VectorMetric::L2,
                embedding: None,
            }),
        )
        .index("sp", IndexType::sparse(16))
        .apply()
        .await?;
    Ok(())
}

/// Creates a vertex of `labels` for each of `ids` that every search finds.
pub(super) async fn create_searchable(session: &Session, labels: &str, ids: &[i64]) -> Result<()> {
    let tx = session.tx().await?;
    for id in ids {
        tx.execute_with(&format!(
            "CREATE (:{labels} {{id: {id}, v: 1, k: 10, body: 'apple', tags: ['a'], \
             emb: [1.0, 0.0], sp: $sp}})"
        ))
        .param(
            "sp",
            Value::SparseVector {
                indices: vec![1],
                values: vec![1.0],
            },
        )
        .run()
        .await?;
    }
    tx.commit().await?;
    Ok(())
}

/// The searches of `label` that do not find exactly `want`.
pub(super) async fn wrong_searches(
    session: &Session,
    of: &str,
    label: &str,
    want: &[i64],
) -> Result<Vec<String>> {
    let mut wrong = Vec::new();
    for (kind, query) in searches(label) {
        let got = ids(session, &query).await?;
        if got != want {
            wrong.push(format!("{of}: {kind}: got {got:?}, want {want:?}"));
        }
    }
    Ok(wrong)
}

/// Leaves the rows of `vids` under `Old` as a flush without the tombstones did:
/// the row of before the vertex left the label is the newest again.
async fn take_tombstones_out(db: &Uni, vids: &[i64]) -> Result<()> {
    let storage = db.storage();
    let of_vids = || {
        FilterExpr::one_of(
            "_vid",
            vids.iter()
                .map(|vid| Scalar::UInt(vid.cast_unsigned()))
                .collect::<Vec<_>>(),
        )
    };
    let tombstones = FilterExpr::all([
        of_vids(),
        FilterExpr::equals("_deleted", Scalar::Bool(true)),
    ]);
    let live = FilterExpr::all([
        of_vids(),
        FilterExpr::equals("_deleted", Scalar::Bool(false)),
    ]);
    let table = "vertices_Old";
    let written = storage
        .backend()
        .count_rows(table, Some(&tombstones))
        .await?;
    ensure!(
        written == vids.len(),
        "premise: {written} tombstones of {vids:?}"
    );
    storage
        .head_backend()
        .delete_rows(table, &tombstones)
        .await?;
    storage.publish_cut().await?;
    let left = storage
        .backend()
        .count_rows(table, Some(&tombstones))
        .await?;
    let live = storage.backend().count_rows(table, Some(&live)).await?;
    ensure!(
        left == 0 && live >= vids.len(),
        "premise: {left} tombstones and {live} live rows"
    );
    Ok(())
}

pub(super) async fn vids(session: &Session, of: &[i64]) -> Result<Vec<i64>> {
    ids(
        session,
        &format!("MATCH (n) WHERE n.id IN {of:?} RETURN id(n) AS id"),
    )
    .await
}

/// A store where `Old` has live rows of vertex 1, which is a `New` with
/// `v = 2`, and of vertex 3, which was deleted. Vertex 2 is an `Old`, vertex 4
/// an `Old` and a `New`, and vertex 5 left `Old` and came back.
pub(super) async fn with_stale_rows(path: &Path) -> Result<Uni> {
    let db = open(path).await?;
    declare_searchable(&db, "Old").await?;
    declare_searchable(&db, "New").await?;
    let session = db.session();
    create_searchable(&session, "Old", &[1, 2, 3, 5]).await?;
    create_searchable(&session, "Old:New", &[4]).await?;
    db.flush().await?;
    // The property in a window of its own, so that the move writes the
    // tombstone on every release.
    run(&session, "MATCH (n:Old {id: 1}) SET n.v = 2").await?;
    db.flush().await?;
    let stale = vids(&session, &[1, 3]).await?;
    run(&session, "MATCH (n:Old {id: 1}) REMOVE n:Old SET n:New").await?;
    run(&session, "MATCH (n:Old {id: 3}) DETACH DELETE n").await?;
    run(&session, "MATCH (n:Old {id: 5}) REMOVE n:Old SET n:New").await?;
    db.flush().await?;
    run(&session, "MATCH (n:New {id: 5}) REMOVE n:New SET n:Old").await?;
    db.flush().await?;
    take_tombstones_out(&db, &stale).await?;
    // The postings of that flush kept the vertices too.
    db.indexes().rebuild("Old", false).await?;
    Ok(db)
}

/// No search of `Old` finds a vertex that left it or was deleted, and those
/// that have it are found.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_of_a_left_label_are_gone_after_an_open() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = with_stale_rows(dir.path()).await?;
    close_as_before(db, dir.path()).await?;

    let mut wrong = Vec::new();
    for round in ["first open", "second open"] {
        let db = open(dir.path()).await?;
        let session = db.session();
        wrong.extend(wrong_searches(&session, round, "Old", &[2, 4, 5]).await?);
        wrong.extend(wrong_searches(&session, round, "New", &[1, 4]).await?);
        db.shutdown().await?;
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A statement on the left label does not reach the living vertex.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_on_a_left_label_reaches_nothing_after_an_open() -> Result<()> {
    let mut wrong = Vec::new();
    for statement in [
        "MATCH (n:Old {id: 1}) DETACH DELETE n",
        "MATCH (n:Old {id: 1}) SET n.v = 99",
    ] {
        let dir = tempfile::tempdir()?;
        let db = with_stale_rows(dir.path()).await?;
        close_as_before(db, dir.path()).await?;
        let db = open(dir.path()).await?;
        let session = db.session();
        run(&session, statement).await?;
        db.flush().await?;
        let found = ids(&session, "MATCH (n {id: 1}) RETURN n.v AS id").await?;
        if found != [2] {
            wrong.push(format!("{statement}: v of vertex 1 is {found:?}, want [2]"));
        }
        db.shutdown().await?;
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A fork made from the damaged store has the rows on its own branch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_of_a_left_label_are_gone_from_a_fork_after_an_open() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = with_stale_rows(dir.path()).await?;
    let fork = db.session().fork("f").await?;
    // A table and a manifest of the fork's own.
    create_searchable(&fork, "Old", &[6]).await?;
    fork.flush().await?;
    drop(fork);
    close_as_before(db, dir.path()).await?;

    let db = open(dir.path()).await?;
    let fork = db.session().fork("f").await?;
    let on_fork = ids(&fork, "MATCH (n:Old) RETURN n.id AS id").await?;
    let on_primary = ids(&db.session(), "MATCH (n:Old) RETURN n.id AS id").await?;
    assert_eq!(
        (on_fork, on_primary),
        (vec![2, 4, 5, 6], vec![2, 4, 5]),
        "fork, primary"
    );
    Ok(())
}

/// An open that finds nothing to mend publishes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mended_store_is_not_mended_again() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = with_stale_rows(dir.path()).await?;
    close_as_before(db, dir.path()).await?;
    open(dir.path()).await?.shutdown().await?;

    let before = published(dir.path())?;
    let db = open(dir.path()).await?;
    assert_eq!(published(dir.path())?, before);
    db.shutdown().await?;
    Ok(())
}

/// A read-only open mends nothing, since it writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_only_open_leaves_the_store_as_it_is() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = with_stale_rows(dir.path()).await?;
    close_as_before(db, dir.path()).await?;
    let before = published(dir.path())?;
    let db = Uni::open(dir.path().to_str().context("utf-8 path")?)
        .config(config())
        .read_only()
        .build()
        .await?;
    let new = ids(&db.session(), "MATCH (n:New) RETURN n.id AS id").await?;
    assert_eq!(new, [1, 4]);
    drop(db);
    assert_eq!(published(dir.path())?, before);
    Ok(())
}

/// Takes `vids` out of the postings of `D`, as the flush of a fork that wrote
/// these vertices did.
pub(super) async fn take_out_of_postings(db: &Uni, vids: &[i64]) -> Result<()> {
    let removed: HashSet<Vid> = vids
        .iter()
        .map(|vid| Vid::new(vid.cast_unsigned()))
        .collect();
    let storage = db.storage();
    let mut indexes = 0;
    for index in &db.schema().current().indexes {
        if index.label() != "D" {
            continue;
        }
        match index {
            IndexDefinition::Inverted(config) => {
                storage
                    .index_manager()
                    .update_inverted_index_incremental(config, &HashMap::new(), &removed)
                    .await?;
            }
            IndexDefinition::Sparse(config) => {
                storage
                    .index_manager()
                    .update_sparse_vector_index_incremental(config, &HashMap::new(), &removed)
                    .await?;
            }
            _ => continue,
        }
        indexes += 1;
    }
    ensure!(indexes == 2, "premise: {indexes} indexes with postings");
    storage.publish_cut().await?;
    Ok(())
}

/// A store with vertices of `ids` under `D`, opened once since they were
/// flushed.
///
/// A flush builds no vector index. The open after it finds that of `D` without
/// an artifact and builds every index of the label, the postings too, on every
/// release. After that no open has a reason to.
pub(super) async fn settled(path: &Path, ids: &[i64]) -> Result<Uni> {
    let db = open(path).await?;
    declare_searchable(&db, "D").await?;
    create_searchable(&db.session(), "D", ids).await?;
    db.flush().await?;
    db.shutdown().await?;
    open(path).await
}

/// The versions of the postings the published manifest names.
fn postings(path: &Path) -> Result<Vec<(String, u64)>> {
    let manifest = path
        .join("storage/catalog/manifests")
        .join(format!("{}.json", published(path)?.trim()));
    let manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(manifest)?)?;
    let tables = manifest["tables"].as_object().context("no tables")?;
    let mut postings = Vec::new();
    for (table, version) in tables {
        if table.ends_with("_inverted") || table.ends_with("_sparse") {
            postings.push((table.clone(), version.as_u64().context("no version")?));
        }
    }
    postings.sort();
    ensure!(postings.len() == 2, "premise: postings {postings:?}");
    Ok(postings)
}

/// Only a fork damaged postings, so a store that never had one keeps its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postings_of_a_store_without_forks_are_not_built_again() -> Result<()> {
    let mut rebuilt = Vec::new();
    for forked in [false, true] {
        let dir = tempfile::tempdir()?;
        let db = settled(dir.path(), &[1, 2, 3]).await?;
        if forked {
            drop(db.session().fork("f").await?);
        }
        close_as_before(db, dir.path()).await?;
        let before = postings(dir.path())?;
        open(dir.path()).await?.shutdown().await?;
        rebuilt.push(postings(dir.path())? != before);
    }
    assert_eq!(rebuilt, [false, true], "never forked, forked");
    Ok(())
}

/// Every search finds all vertices again, whether the fork still exists or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postings_a_fork_took_out_are_back_after_an_open() -> Result<()> {
    let mut wrong = Vec::new();
    for fork_dropped in [false, true] {
        let dir = tempfile::tempdir()?;
        let db = settled(dir.path(), &[1, 2, 3]).await?;
        let session = db.session();
        drop(session.fork("f").await?);
        let taken = vids(&session, &[1, 3]).await?;
        take_out_of_postings(&db, &taken).await?;
        let damaged = wrong_searches(&session, "damaged", "D", &[1, 2, 3]).await?;
        ensure!(
            damaged.len() == 2,
            "premise: the inverted and the sparse search are wrong: {damaged:?}"
        );
        if fork_dropped {
            db.drop_fork("f").await?;
        }
        drop(session);
        db.shutdown().await?;
        let db = open(dir.path()).await?;
        let still = wrong_searches(&db.session(), "still", "D", &[1, 2, 3]).await?;
        ensure!(
            still.len() == 2,
            "premise: an open without the repair does not mend them: {still:?}"
        );
        close_as_before(db, dir.path()).await?;

        for round in ["first open", "second open"] {
            let db = open(dir.path()).await?;
            let of = format!("fork dropped: {fork_dropped}, {round}");
            wrong.extend(wrong_searches(&db.session(), &of, "D", &[1, 2, 3]).await?);
            db.shutdown().await?;
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The rows of a deleted label table come back from the table of all vertices,
/// also when the label was written to after the loss.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deleted_staging_table_is_filled_again_by_an_open() -> Result<()> {
    let mut wrong = Vec::new();
    for label in ["X_staging", "staging"] {
        for written_after in [false, true] {
            let dir = tempfile::tempdir()?;
            let db = open(dir.path()).await?;
            declare_searchable(&db, "X").await?;
            declare_searchable(&db, label).await?;
            let session = db.session();
            create_searchable(&session, "X", &[7]).await?;
            create_searchable(&session, label, &[1, 2, 3]).await?;
            db.flush().await?;
            run(&session, &format!("MATCH (n:{label} {{id: 2}}) DELETE n")).await?;
            db.flush().await?;

            let table = format!("vertices_{label}");
            db.storage().head_backend().drop_table(&table).await?;
            let mut want = vec![1, 3];
            if written_after {
                create_searchable(&session, label, &[4]).await?;
                db.flush().await?;
                want.push(4);
            }
            close_as_before(db, dir.path()).await?;

            for round in ["first open", "second open"] {
                let db = open(dir.path()).await?;
                let of = format!("{label}, written after: {written_after}, {round}");
                wrong.extend(wrong_searches(&db.session(), &of, label, &want).await?);
                wrong.extend(wrong_searches(&db.session(), &of, "X", &[7]).await?);
                db.shutdown().await?;
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A fork made before the table of `staging` was deleted lost its branch of it
/// too. Its other tables read, and its state can be asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_without_its_branch_of_a_deleted_table_opens() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = with_stale_rows(dir.path()).await?;
    declare_searchable(&db, "staging").await?;
    create_searchable(&db.session(), "staging", &[7]).await?;
    db.flush().await?;
    drop(db.session().fork("f").await?);
    close_as_before(db, dir.path()).await?;
    std::fs::remove_dir_all(label_table(dir.path(), "staging")?)?;

    for round in ["first open", "second open"] {
        let db = open(dir.path()).await?;
        let session = db.session();
        let of_staging = "MATCH (n:staging) RETURN n.id AS id";
        assert_eq!(ids(&session, of_staging).await?, [7], "{round}, primary");
        let checks = db.check_forks(None).await?;
        let lost: Vec<&str> = checks[0]
            .tables
            .iter()
            .filter(|table| table.is_unreadable())
            .map(|table| table.table.as_str())
            .collect();
        assert_eq!(lost, ["vertices_staging"], "{round}");
        let fork = session.fork("f").await.with_context(|| round.to_string())?;
        let old = ids(&fork, "MATCH (n:Old) RETURN n.id AS id").await?;
        assert_eq!(old, [2, 4, 5], "{round}, fork");
        match fork.query(of_staging).await {
            Err(uni_db::UniError::ForkDamaged { tables, .. }) => {
                assert_eq!(tables, ["vertices_staging"], "{round}");
            }
            other => anyhow::bail!("{round}: expected the damage, got {other:?}"),
        }
        drop(fork);
        db.shutdown().await?;
    }
    Ok(())
}

/// The dataset of the table of `label`. How its file is spelled depends on the
/// case of the label.
fn label_table(path: &Path, label: &str) -> Result<PathBuf> {
    let table = format!("vertices_{label}");
    let mut found = Vec::new();
    for entry in std::fs::read_dir(path.join("storage"))? {
        let path = entry?.path();
        let file = path
            .file_name()
            .and_then(|name| name.to_str()?.strip_suffix(".lance"));
        if file.is_some_and(|f| uni_store::backend::table_names::table_of_file(f) == table) {
            found.push(path);
        }
    }
    ensure!(found.len() == 1, "premise: tables of {label}: {found:?}");
    found.pop().context("one table")
}

/// The open that deleted the table told no manifest: the latest still names a
/// version of it that is gone, higher than those of the table made in its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_staging_table_deleted_behind_its_manifest_is_filled_again() -> Result<()> {
    let mut wrong = Vec::new();
    for label in ["X_staging", "staging"] {
        let dir = tempfile::tempdir()?;
        let db = open(dir.path()).await?;
        declare_searchable(&db, "X").await?;
        declare_searchable(&db, label).await?;
        create_searchable(&db.session(), label, &[1, 2, 3]).await?;
        db.flush().await?;
        close_as_before(db, dir.path()).await?;
        std::fs::remove_dir_all(label_table(dir.path(), label)?)?;

        for round in ["first open", "second open"] {
            let db = open(dir.path()).await?;
            let of = format!("{label}, {round}");
            wrong.extend(wrong_searches(&db.session(), &of, label, &[1, 2, 3]).await?);
            db.shutdown().await?;
        }
        // Nothing is missing any more, so the third open publishes nothing.
        // Looked at before the shutdown, which always publishes.
        let before = published(dir.path())?;
        let db = open(dir.path()).await?;
        if published(dir.path())? != before {
            wrong.push(format!("{label}: filled again though nothing was missing"));
        }
        db.shutdown().await?;
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
