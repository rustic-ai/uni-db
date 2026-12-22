// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `CREATE INDEX` / `CREATE VECTOR INDEX` options are honoured or refused.
//!
//! A scalar index's `OPTIONS` were never read (every index was a BTree), its
//! `WHERE` was stored and a full index built, an unknown or miscased vector
//! `type` became IVF_PQ, and a vector option nobody read (`metrc`) or of the
//! wrong type (`m: 'x'`) was dropped.

use anyhow::Result;
use uni_db::Uni;
use uni_db::core::schema::{IndexDefinition, ScalarIndexType, VectorIndexType};

use super::text;

async fn run(db: &Uni, stmt: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(stmt).await?;
    tx.commit().await?;
    Ok(())
}

async fn open() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    run(
        &db,
        "CREATE LABEL Item (code STRING, n INT64, tags LIST<STRING>, emb VECTOR(4))",
    )
    .await?;
    Ok(db)
}

fn index(db: &Uni, name: &str) -> Option<IndexDefinition> {
    db.schema_manager()
        .schema()
        .indexes
        .iter()
        .find(|i| i.name() == name)
        .cloned()
}

fn scalar_type(db: &Uni, name: &str) -> ScalarIndexType {
    match index(db, name) {
        Some(IndexDefinition::Scalar(cfg)) => cfg.index_type,
        other => panic!("{name} is not a scalar index: {other:?}"),
    }
}

fn vector_type(db: &Uni, name: &str) -> VectorIndexType {
    match index(db, name) {
        Some(IndexDefinition::Vector(cfg)) => cfg.index_type,
        other => panic!("{name} is not a vector index: {other:?}"),
    }
}

#[tokio::test]
async fn scalar_index_type_option_is_honoured() -> Result<()> {
    let db = open().await?;
    run(
        &db,
        "CREATE INDEX by_code FOR (i:Item) ON (i.code) OPTIONS {type: 'bitmap'}",
    )
    .await?;
    assert_eq!(scalar_type(&db, "by_code"), ScalarIndexType::Bitmap);
    run(
        &db,
        "CREATE INDEX by_n FOR (i:Item) ON (i.n) OPTIONS {type: 'hash'}",
    )
    .await?;
    assert_eq!(scalar_type(&db, "by_n"), ScalarIndexType::Hash);
    run(&db, "CREATE INDEX by_n2 FOR (i:Item) ON (i.n)").await?;
    assert_eq!(scalar_type(&db, "by_n2"), ScalarIndexType::BTree);
    Ok(())
}

#[tokio::test]
async fn scalar_index_unknown_option_and_value_are_refused() -> Result<()> {
    let db = open().await?;
    let err = run(
        &db,
        "CREATE INDEX by_code FOR (i:Item) ON (i.code) OPTIONS {typ: 'bitmap'}",
    )
    .await
    .expect_err("an unknown scalar index option must be refused");
    assert!(text(&err).contains("typ"), "{}", text(&err));

    let err = run(
        &db,
        "CREATE INDEX by_code FOR (i:Item) ON (i.code) OPTIONS {type: 'bitmpa'}",
    )
    .await
    .expect_err("an unknown scalar index type must be refused");
    assert!(text(&err).contains("bitmpa"), "{}", text(&err));
    assert!(
        index(&db, "by_code").is_none(),
        "a refused index is not declared"
    );
    Ok(())
}

#[tokio::test]
async fn partial_index_where_is_refused() -> Result<()> {
    let db = open().await?;
    let err = run(
        &db,
        "CREATE INDEX small_n FOR (i:Item) ON (i.n) WHERE i.n > 10",
    )
    .await
    .expect_err("a partial index is not supported and must be refused");
    let msg = text(&err);
    assert!(msg.contains("WHERE") && msg.contains("partial"), "{msg}");
    assert!(
        index(&db, "small_n").is_none(),
        "a refused index is not declared"
    );
    Ok(())
}

#[tokio::test]
async fn index_variable_must_match_the_for_variable() -> Result<()> {
    let db = open().await?;
    let err = run(&db, "CREATE INDEX by_code FOR (i:Item) ON (x.code)")
        .await
        .expect_err("an ON expression over another variable must be refused");
    assert!(text(&err).contains('x'), "{}", text(&err));
    let err = run(
        &db,
        "CREATE VECTOR INDEX by_emb FOR (i:Item) ON (x.emb) OPTIONS {type: 'flat'}",
    )
    .await
    .expect_err("a vector ON expression over another variable must be refused");
    assert!(text(&err).contains('x'), "{}", text(&err));
    Ok(())
}

#[tokio::test]
async fn vector_index_unknown_type_is_refused() -> Result<()> {
    let db = open().await?;
    for ty in ["hsnw", "HNSW", "ivf-pq"] {
        let err = run(
            &db,
            &format!("CREATE VECTOR INDEX v FOR (i:Item) ON (i.emb) OPTIONS {{type: '{ty}'}}"),
        )
        .await
        .expect_err("an unknown vector index type must be refused");
        assert!(text(&err).contains(ty), "{ty}: {}", text(&err));
        assert!(
            index(&db, "v").is_none(),
            "{ty}: a refused index is not declared"
        );
    }
    let err = run(
        &db,
        "CREATE VECTOR INDEX v FOR (i:Item) ON (i.emb) \
         OPTIONS {type: 'muvera', inner: 'hsnw'}",
    )
    .await
    .expect_err("an unknown MUVERA inner type must be refused");
    assert!(text(&err).contains("hsnw"), "{}", text(&err));
    Ok(())
}

#[tokio::test]
async fn vector_index_unknown_option_is_refused() -> Result<()> {
    let db = open().await?;
    let err = run(
        &db,
        "CREATE VECTOR INDEX v FOR (i:Item) ON (i.emb) OPTIONS {type: 'flat', metrc: 'l2'}",
    )
    .await
    .expect_err("an unknown vector index option must be refused");
    assert!(text(&err).contains("metrc"), "{}", text(&err));

    // An option of another index type is not silently dropped either.
    let err = run(
        &db,
        "CREATE VECTOR INDEX v FOR (i:Item) ON (i.emb) OPTIONS {type: 'ivf_pq', m: 16}",
    )
    .await
    .expect_err("an HNSW option on an IVF_PQ index must be refused");
    assert!(text(&err).contains("'m'"), "{}", text(&err));
    Ok(())
}

#[tokio::test]
async fn vector_index_wrong_typed_option_is_refused() -> Result<()> {
    let db = open().await?;
    for opts in [
        "{type: 'hnsw', m: 'sixteen'}",
        "{type: 'hnsw', m: 1.5}",
        "{type: 'ivf_flat', partitions: 5000000000}",
        "{type: 'ivf_pq', num_bits: 300}",
    ] {
        let err = run(
            &db,
            &format!("CREATE VECTOR INDEX v FOR (i:Item) ON (i.emb) OPTIONS {opts}"),
        )
        .await
        .expect_err("a vector option of the wrong type or range must be refused");
        let _ = text(&err);
        assert!(
            index(&db, "v").is_none(),
            "{opts}: a refused index is not declared"
        );
    }
    Ok(())
}

#[tokio::test]
async fn vector_index_known_options_are_honoured() -> Result<()> {
    let db = open().await?;
    // A quoted integer is documented and keeps working.
    run(
        &db,
        "CREATE VECTOR INDEX v FOR (i:Item) ON (i.emb) \
         OPTIONS {type: 'hnsw_flat', m: '24', ef_construction: 100, metric: 'l2'}",
    )
    .await?;
    match vector_type(&db, "v") {
        VectorIndexType::HnswFlat {
            m, ef_construction, ..
        } => assert_eq!((m, ef_construction), (24, 100)),
        other => panic!("expected HNSW_FLAT, got {other:?}"),
    }
    Ok(())
}
