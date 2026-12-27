// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `uni.schema.*` option maps refuse keys they do not read.
//!
//! The procedures decoded their option maps leniently: a misspelled key was
//! dropped, `dimensions` was accepted and never read, an unknown vector
//! `algorithm` became IVF_PQ, and options of another index type were ignored.

use anyhow::Result;
use uni_db::Uni;
use uni_db::core::schema::{IndexDefinition, VectorIndexType};

use super::text;

async fn run(db: &Uni, stmt: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(stmt).await?;
    tx.commit().await?;
    Ok(())
}

async fn open() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    run(&db, "CREATE LABEL Item (code STRING, emb VECTOR(4))").await?;
    Ok(db)
}

fn has_index_on(db: &Uni, label: &str, property: &str) -> bool {
    db.schema_manager()
        .schema()
        .indexes
        .iter()
        .any(|i| match i {
            IndexDefinition::Scalar(c) => c.label == label && c.properties == [property],
            IndexDefinition::Vector(c) => c.label == label && c.property == property,
            _ => false,
        })
}

#[tokio::test]
async fn create_label_refuses_an_unknown_key() -> Result<()> {
    let db = open().await?;
    let err = run(
        &db,
        "CALL uni.schema.createLabel('Thing', {propertes: {name: {type: 'STRING'}}})",
    )
    .await
    .expect_err("a misspelled createLabel key must be refused");
    assert!(text(&err).contains("propertes"), "{}", text(&err));
    assert!(!db.schema_manager().schema().labels.contains_key("Thing"));

    let err = run(
        &db,
        "CALL uni.schema.createLabel('Thing', {properties: {name: {type: 'STRING', nulable: false}}})",
    )
    .await
    .expect_err("a misspelled property key must be refused");
    assert!(text(&err).contains("nulable"), "{}", text(&err));
    Ok(())
}

#[tokio::test]
async fn create_index_refuses_an_unknown_key() -> Result<()> {
    let db = open().await?;
    let err = run(
        &db,
        "CALL uni.schema.createIndex('Item', 'code', {type: 'BTREE', metrc: 'l2'})",
    )
    .await
    .expect_err("an unknown createIndex key must be refused");
    assert!(text(&err).contains("metrc"), "{}", text(&err));
    assert!(!has_index_on(&db, "Item", "code"));
    Ok(())
}

#[tokio::test]
async fn create_index_refuses_options_of_another_index_type() -> Result<()> {
    let db = open().await?;
    let err = run(
        &db,
        "CALL uni.schema.createIndex('Item', 'code', {type: 'BTREE', partitions: 8})",
    )
    .await
    .expect_err("a vector option on a BTREE index must be refused");
    assert!(text(&err).contains("partitions"), "{}", text(&err));
    Ok(())
}

#[tokio::test]
async fn create_index_refuses_an_unknown_vector_algorithm() -> Result<()> {
    let db = open().await?;
    let err = run(
        &db,
        "CALL uni.schema.createIndex('Item', 'emb', {type: 'VECTOR', algorithm: 'hsnw'})",
    )
    .await
    .expect_err("an unknown vector algorithm must be refused");
    assert!(text(&err).contains("hsnw"), "{}", text(&err));
    assert!(!has_index_on(&db, "Item", "emb"));
    Ok(())
}

#[tokio::test]
async fn create_index_refuses_dimensions() -> Result<()> {
    let db = open().await?;
    let err = run(
        &db,
        "CALL uni.schema.createIndex('Item', 'emb', {type: 'VECTOR', dimensions: 4})",
    )
    .await
    .expect_err("`dimensions` is not read and must be refused");
    assert!(text(&err).contains("dimensions"), "{}", text(&err));
    Ok(())
}

#[tokio::test]
async fn create_index_honours_vector_options() -> Result<()> {
    let db = open().await?;
    run(
        &db,
        "CALL uni.schema.createIndex('Item', 'emb', \
         {type: 'VECTOR', algorithm: 'hnsw_flat', m: 12, metric: 'l2', name: 'emb_idx'})",
    )
    .await?;
    let schema = db.schema_manager().schema();
    let idx = schema
        .indexes
        .iter()
        .find(|i| i.name() == "emb_idx")
        .expect("the named index is declared");
    match idx {
        IndexDefinition::Vector(c) => {
            assert!(matches!(
                c.index_type,
                VectorIndexType::HnswFlat { m: 12, .. }
            ));
        }
        other => panic!("expected a vector index, got {other:?}"),
    }
    Ok(())
}
