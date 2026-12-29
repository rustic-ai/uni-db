// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A full-text index build that the storage engine refuses is an error of the
//! statement that asked for it, and a drop that fails leaves the index declared.
//!
//! The refused build was logged only, and the statement succeeded. Now the index
//! is recorded `STALE`, its other parts and the label's other indexes are built,
//! searches read every row, and a rebuild builds the rest.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     -E 'test(full_text_build_reported_resilience)'

#![cfg(feature = "failpoints")]

// Rust guideline compliant

use std::collections::BTreeSet;

use anyhow::{Context, Result};
use uni_db::core::schema::IndexStatus;
use uni_db::{DataType, IndexType, ScalarType, Uni, UniError};

/// The failpoint at the start of the storage engine's full-text index build.
const BUILD: &str = "lance::create-fts-index";

/// The failpoint at the start of the storage engine's drop of an index.
const DROP: &str = "lance::drop-index";

/// Two flushed rows, one with `apple` in each text, and a scalar index on `k`.
async fn populated() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Doc")
        .property("k", DataType::Int64)
        .property_nullable("title", DataType::String)
        .property_nullable("body", DataType::String)
        .property_nullable("doc", DataType::CypherValue)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (:Doc {k: 1, title: 'apple', body: 'plain', doc: {t: 'apple'}}), \
                (:Doc {k: 2, title: 'plain', body: 'apple', doc: {t: 'plain'}})",
    )
    .await?;
    tx.commit().await?;
    db.flush().await?;
    db.session()
        .run("CREATE INDEX doc_k FOR (d:Doc) ON (d.k)")
        .await?;
    Ok(db)
}

fn status(db: &Uni, index: &str) -> Option<IndexStatus> {
    let all = db.indexes().list(None);
    let found = all.iter().find(|known| known.name() == index);
    found.map(|known| known.metadata().status.clone())
}

/// The names of the indexes storage has on `Doc`'s table.
async fn artifacts(db: &Uni) -> Result<BTreeSet<String>> {
    let stored = db
        .storage()
        .head_backend()
        .list_indexes("vertices_Doc")
        .await?;
    Ok(stored.into_iter().map(|index| index.name).collect())
}

/// The rows whose `property` has the word `apple`.
async fn apples(db: &Uni, property: &str) -> Result<Vec<i64>> {
    let found = db
        .session()
        .query(&format!(
            "CALL uni.fts.query('Doc', '{property}', 'apple', 10) YIELD node RETURN node.k AS k"
        ))
        .await?;
    let keys = found.rows().iter().map(|row| row.get::<i64>("k"));
    Ok(keys.collect::<Result<_, _>>()?)
}

/// Declares a full-text index through `route`; returns its name.
async fn declare(db: &Uni, route: &str) -> (&'static str, Result<(), UniError>) {
    let session = db.session();
    match route {
        "text" => (
            "words",
            session
                .run("CREATE FULLTEXT INDEX words FOR (d:Doc) ON EACH [d.title, d.body]")
                .await
                .map(drop),
        ),
        "json" => (
            "by_doc",
            session
                .run("CREATE JSON FULLTEXT INDEX by_doc FOR (d:Doc) ON doc")
                .await
                .map(drop),
        ),
        _ => (
            "fts_Doc_title",
            db.schema()
                .label("Doc")
                .index("title", IndexType::FullText)
                .index("k", IndexType::Scalar(ScalarType::BTree))
                .apply()
                .await
                .map(drop),
        ),
    }
}

/// Each route returns the error and records the index `STALE`; searches still
/// answer, and a rebuild builds it.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_build_is_reported() -> Result<()> {
    for route in ["text", "json", "builder"] {
        let db = populated().await?;
        fail::cfg(BUILD, "return").unwrap();
        let (index, declared) = declare(&db, route).await;
        let rebuilt = db.indexes().rebuild("Doc", false).await;
        fail::remove(BUILD);

        for error in [
            declared.expect_err(route).to_string(),
            rebuilt.expect_err(route).to_string(),
        ] {
            assert!(
                error.contains(index) && error.contains("STALE") && error.contains("build refused"),
                "{route}: {error}"
            );
        }
        assert_eq!(status(&db, index), Some(IndexStatus::Stale), "{route}");
        assert_eq!(status(&db, "doc_k"), Some(IndexStatus::Online), "{route}");
        let stored = artifacts(&db).await?;
        assert!(stored.contains("doc_k"), "{route}: {stored:?}");
        assert!(
            !stored.iter().any(|name| name.starts_with(index)),
            "{route}: {stored:?}"
        );
        if route == "builder" {
            assert_eq!(status(&db, "idx_Doc_k"), Some(IndexStatus::Online));
        }
        assert_eq!(apples(&db, "title").await?, [1], "{route}");
        assert_eq!(apples(&db, "body").await?, [2], "{route}");

        db.indexes().rebuild("Doc", false).await?;
        assert_eq!(status(&db, index), Some(IndexStatus::Online), "{route}");
        let stored = artifacts(&db).await?;
        assert!(
            stored.iter().any(|name| name.starts_with(index)),
            "{route}: {stored:?}"
        );
        assert_eq!(apples(&db, "title").await?, [1], "{route}: rebuilt");
    }
    Ok(())
}

/// One property whose index is refused does not stop that of the next, and the
/// next flush builds the one that is missing.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_part_does_not_stop_the_others() -> Result<()> {
    let db = populated().await?;
    fail::cfg(BUILD, "1*return->off").unwrap();
    let (index, declared) = declare(&db, "text").await;
    fail::remove(BUILD);
    declared.expect_err("the refused part is reported");
    assert_eq!(status(&db, index), Some(IndexStatus::Stale));
    let stored = artifacts(&db).await?;
    assert!(stored.contains("words__body"), "{stored:?}");
    assert!(!stored.contains("words__title"), "{stored:?}");
    assert_eq!(apples(&db, "title").await?, [1]);
    assert_eq!(apples(&db, "body").await?, [2]);

    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Doc {k: 3, title: 'plain'})").await?;
    tx.commit().await?;
    db.flush().await?;
    assert_eq!(status(&db, index), Some(IndexStatus::Online));
    let stored = artifacts(&db).await?;
    assert!(stored.contains("words__title"), "{stored:?}");
    Ok(())
}

/// A drop that fails, at the first part or after it, is an error and leaves the
/// index declared; the same drop, asked for again, ends it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_drop_leaves_the_index_declared() -> Result<()> {
    for drop in ["DROP INDEX words", "CALL uni.schema.dropIndex('words')"] {
        for (fault, left, state) in [
            ("return", 2, IndexStatus::Online),
            ("1*off->return", 1, IndexStatus::Stale),
        ] {
            let what = format!("{drop}, {fault}");
            let db = populated().await?;
            declare(&db, "text").await.1?;
            fail::cfg(DROP, fault).unwrap();
            let dropped = db.session().run(drop).await;
            fail::remove(DROP);
            let error = dropped.expect_err("the drop fails").to_string();
            assert!(
                error.contains("still declared") && error.contains("drop refused"),
                "{what}: {error}"
            );
            assert_eq!(status(&db, "words"), Some(state), "{what}");
            let parts =
                |stored: BTreeSet<String>| stored.iter().filter(|n| n.starts_with("words")).count();
            assert_eq!(parts(artifacts(&db).await?), left, "{what}");
            assert_eq!(apples(&db, "title").await?, [1], "{what}");
            assert_eq!(apples(&db, "body").await?, [2], "{what}");

            db.session().run(drop).await.with_context(|| what.clone())?;
            assert_eq!(status(&db, "words"), None, "{what}");
            assert_eq!(parts(artifacts(&db).await?), 0, "{what}");
        }
    }
    Ok(())
}
