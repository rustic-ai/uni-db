// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An index the build would refuse is refused with the declaration, before the
//! catalog publishes anything; an index whose build fails after publishing is
//! recorded `FAILED`.
//!
//! `SchemaBuilder::apply`, `uni.schema.createIndex` and
//! `uni.schema.createLabel` published the catalog and built the indexes after.
//! The checks that depend only on the schema (a vector index needs a declared
//! `VECTOR(N)` property, PQ sub-vectors must divide the dimension, a full-text
//! analyzer must be valid) ran in the build, so a refused build left the
//! labels of the batch behind and the index recorded `ONLINE` with nothing on
//! disk.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(index_declaration_refused_before_publish)'

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, IndexType, Uni, VectorAlgo, VectorIndexCfg, VectorMetric};

fn vector(algorithm: VectorAlgo) -> IndexType {
    IndexType::Vector(VectorIndexCfg {
        algorithm,
        metric: VectorMetric::L2,
        embedding: None,
    })
}

/// Whether `db`'s catalog records an index named `name`.
fn has_index(db: &Uni, name: &str) -> bool {
    db.schema_manager()
        .schema()
        .indexes
        .iter()
        .any(|i| i.name() == name)
}

/// A vector index on a `STRING` property refuses the whole batch: neither
/// label is declared and no index is recorded.
#[tokio::test]
async fn index_declaration_refused_before_publish_vector_on_string() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let err = db
        .schema()
        .label("G")
        .property("name", DataType::String)
        .label("B")
        .property("title", DataType::String)
        .index("title", vector(VectorAlgo::Flat))
        .apply()
        .await
        .expect_err("a vector index on a STRING property must be refused");
    assert!(
        err.to_string().contains("VECTOR(N)"),
        "the refusal names what to declare: {err}"
    );
    assert!(!db.label_exists("G").await?, "label G published");
    assert!(!db.label_exists("B").await?, "label B published");
    assert!(
        !has_index(&db, "idx_B_title"),
        "the refused index is recorded"
    );
    Ok(())
}

/// PQ sub-vectors that do not divide the dimension are refused up front.
#[tokio::test]
async fn index_declaration_refused_before_publish_pq_sub_vectors() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let err = db
        .schema()
        .label("D")
        .property("emb", DataType::Vector { dimensions: 10 })
        .index(
            "emb",
            vector(VectorAlgo::IvfPq {
                partitions: 4,
                sub_vectors: 3,
            }),
        )
        .apply()
        .await
        .expect_err("3 sub-vectors cannot divide dimension 10");
    assert!(err.to_string().contains("num_sub_vectors"), "{err}");
    assert!(!db.label_exists("D").await?, "label D published");
    assert!(!has_index(&db, "idx_D_emb"));
    Ok(())
}

/// `uni.schema.createIndex` and `uni.schema.createLabel` refuse a vector index
/// on a `STRING` property before recording it (or the label).
#[tokio::test]
async fn index_declaration_refused_before_publish_procedures() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Doc")
        .property("title", DataType::String)
        .apply()
        .await?;
    let session = db.session();
    let err = session
        .run("CALL uni.schema.createIndex('Doc', 'title', {type: 'VECTOR', name: 'v_title'})")
        .await
        .expect_err("createIndex: a vector index on a STRING property");
    assert!(err.to_string().contains("VECTOR(N)"), "{err}");
    assert!(!has_index(&db, "v_title"), "createIndex recorded it");

    let err = session
        .run(
            "CALL uni.schema.createLabel('Ghost', {properties: {title: {type: 'STRING'}}, \
             indexes: [{property: 'title', type: 'VECTOR', name: 'v_ghost'}]})",
        )
        .await
        .expect_err("createLabel: a vector index on a STRING property");
    assert!(err.to_string().contains("VECTOR(N)"), "{err}");
    assert!(!has_index(&db, "v_ghost"), "createLabel recorded the index");
    assert!(
        !db.label_exists("Ghost").await?,
        "createLabel published the label"
    );
    Ok(())
}
