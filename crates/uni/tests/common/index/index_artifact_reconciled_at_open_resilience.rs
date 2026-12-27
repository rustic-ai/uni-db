// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An index the catalog records `ONLINE` or `BUILDING` with no artifact on
//! disk is found at the next writable open, marked `STALE` and rebuilt.
//!
//! The declaration paths publish an index and then build it. A crash between
//! the two (here: a panic at the scalar build's failpoint, before anything can
//! record the failure) left the index `ONLINE` with nothing built, for good. A
//! vector index declared before its label had a table was left the same way
//! after the first flush, which builds scalar and full-text indexes only. And
//! `BUILDING`, recorded by a rebuild that did not finish, is skipped by every
//! rebuild trigger.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     -E 'test(index_artifact_reconciled_at_open_resilience)'

#![cfg(feature = "failpoints")]

// Rust guideline compliant

use anyhow::Result;
use futures::FutureExt;
use uni_db::{DataType, IndexType, ScalarType, Uni, VectorAlgo, VectorIndexCfg, VectorMetric};

/// The failpoint in the scalar index build (`IndexManager`).
const SEAM: &str = "index_manager::scalar-build";

/// The status `uni.schema.indexes` lists for the index `name`.
async fn status(db: &Uni, name: &str) -> Result<String> {
    let rows = db
        .session()
        .query("CALL uni.schema.indexes() YIELD name, state RETURN name, state")
        .await?;
    for row in rows.rows() {
        if row.get::<String>("name")? == name {
            return Ok(row.get::<String>("state")?);
        }
    }
    Ok("absent".to_string())
}

/// The physical indexes on `label`'s table: (name, columns).
async fn artifacts(db: &Uni, label: &str) -> Result<Vec<(String, Vec<String>)>> {
    Ok(db
        .storage()
        .head_backend()
        .list_indexes(&format!("vertices_{label}"))
        .await?
        .into_iter()
        .map(|i| (i.name, i.columns))
        .collect())
}

/// A file-backed store with `Item {n}` holding two flushed rows.
async fn populated(path: &str) -> Result<Uni> {
    let db = Uni::open(path).build().await?;
    db.schema()
        .label("Item")
        .property("n", DataType::Int64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Item {n: 1}), (:Item {n: 2})").await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(db)
}

/// A crash inside the build of a published scalar index.
#[tokio::test]
async fn index_artifact_reconciled_at_open_after_a_crashed_build() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf8");
    {
        let db = populated(path).await?;
        fail::cfg(SEAM, "panic").unwrap();
        let crashed = std::panic::AssertUnwindSafe(
            db.schema()
                .label("Item")
                .property("n", DataType::Int64)
                .index("n", IndexType::Scalar(ScalarType::BTree))
                .apply(),
        )
        .catch_unwind()
        .await;
        fail::remove(SEAM);
        assert!(crashed.is_err(), "control: the build was cut short");
        assert!(
            !artifacts(&db, "Item")
                .await?
                .iter()
                .any(|(_, cols)| cols == &["n".to_string()]),
            "control: nothing was built"
        );
    }

    let db = Uni::open(path).build().await?;
    let built = artifacts(&db, "Item").await?;
    assert!(
        built.iter().any(|(_, cols)| cols == &["n".to_string()]),
        "the published index has no artifact after a reopen: {built:?}"
    );
    assert_eq!(status(&db, "idx_Item_n").await?, "ONLINE");
    let rows = db
        .session()
        .query("MATCH (i:Item) WHERE i.n = 2 RETURN count(i) AS c")
        .await?;
    assert_eq!(rows.rows()[0].get::<i64>("c")?, 1);
    Ok(())
}

/// A vector index declared before its label had a table, then rows flushed.
#[tokio::test]
async fn index_artifact_reconciled_at_open_for_a_deferred_vector_index() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf8");
    {
        let db = Uni::open(path).build().await?;
        db.schema()
            .label("Doc")
            .property("emb", DataType::Vector { dimensions: 4 })
            .index(
                "emb",
                IndexType::Vector(VectorIndexCfg {
                    algorithm: VectorAlgo::Flat,
                    metric: VectorMetric::Cosine,
                    embedding: None,
                }),
            )
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:Doc {emb: [1.0, 0.0, 0.0, 0.0]}), (:Doc {emb: [0.0, 1.0, 0.0, 0.0]})")
            .await?;
        tx.commit().await?;
        db.flush().await?;
        assert!(
            !artifacts(&db, "Doc")
                .await?
                .iter()
                .any(|(_, cols)| cols == &["emb".to_string()]),
            "control: the flush built no vector index"
        );
    }

    let db = Uni::open(path).build().await?;
    let built = artifacts(&db, "Doc").await?;
    assert!(
        built.iter().any(|(_, cols)| cols == &["emb".to_string()]),
        "the deferred vector index has no artifact after a reopen: {built:?}"
    );
    Ok(())
}

/// An index left `BUILDING` by a rebuild that did not finish.
#[tokio::test]
async fn index_artifact_reconciled_at_open_after_an_unfinished_rebuild() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf8");
    {
        let db = populated(path).await?;
        db.schema()
            .label("Item")
            .property("n", DataType::Int64)
            .index("n", IndexType::Scalar(ScalarType::BTree))
            .apply()
            .await?;
        assert_eq!(status(&db, "idx_Item_n").await?, "ONLINE");
        // What a rebuild records before it builds, persisted by a save that
        // ran before the process died.
        let storage = db.storage();
        storage
            .schema_manager()
            .update_index_metadata("idx_Item_n", |m| {
                m.status = uni_common::core::schema::IndexStatus::Building;
            })?;
        storage.schema_manager().save().await?;
    }

    let db = Uni::open(path).build().await?;
    assert_eq!(status(&db, "idx_Item_n").await?, "ONLINE");
    Ok(())
}
