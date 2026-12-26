// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A vector index build that the storage engine refuses is an error of the
//! statement that asked for it, and leaves a consistent catalog.
//!
//! The statement reported success, with the index recorded and never built. Now
//! the declaration stays, recorded `STALE`, so that searches keep the declared
//! metric and a rebuild can build the index; and every other index of the label
//! is built all the same.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     -E 'test(index_build_reported_resilience)'

#![cfg(feature = "failpoints")]

// Rust guideline compliant

use std::collections::{BTreeSet, HashMap};

use anyhow::{Context, Result};
use uni_db::{
    DataType, IndexType, ScalarType, Uni, UniError, Value, VectorAlgo, VectorIndexCfg, VectorMetric,
};

/// The failpoint at the start of the storage engine's vector index build.
const SEAM: &str = "lance::create-vector-index";

/// Every index `uni.schema.indexes` lists, with its status.
async fn statuses(db: &Uni) -> Result<HashMap<String, String>> {
    let rows = db
        .session()
        .query("CALL uni.schema.indexes() YIELD name, state RETURN name, state")
        .await?;
    rows.rows()
        .iter()
        .map(|row| Ok((row.get::<String>("name")?, row.get::<String>("state")?)))
        .collect()
}

/// The names of the indexes storage has on `Doc`'s table.
async fn artifacts(db: &Uni) -> Result<BTreeSet<String>> {
    Ok(db
        .storage()
        .head_backend()
        .list_indexes("vertices_Doc")
        .await?
        .into_iter()
        .map(|index| index.name)
        .collect())
}

/// Row 0 has the angle of the query and is far from it; row 1 is near it at
/// another angle. The rest are neither.
fn vector(k: i64) -> Value {
    Value::Vector(match k {
        0 => vec![10.0, 0.0],
        1 => vec![1.0, 1.0],
        _ => vec![-1.0, k as f32],
    })
}

async fn nearest(db: &Uni) -> Result<i64> {
    let found = db
        .session()
        .query("CALL uni.vector.query('Doc', 'emb', [1.0, 0.0], 1) YIELD node RETURN node.k AS k")
        .await?;
    Ok(found.rows()[0].get::<i64>("k")?)
}

/// Eight flushed rows of `Doc {k, emb, other, tokens}` and a scalar index on `k`.
async fn populate(db: &Uni) -> Result<()> {
    db.schema()
        .label("Doc")
        .property("k", DataType::Int64)
        .property("emb", DataType::Vector { dimensions: 2 })
        .property("other", DataType::Vector { dimensions: 2 })
        .property(
            "tokens",
            DataType::List(Box::new(DataType::Vector { dimensions: 2 })),
        )
        .apply()
        .await?;
    let rows = (0..8)
        .map(|k| {
            HashMap::from([
                ("k".to_string(), Value::Int(k)),
                ("emb".to_string(), vector(k)),
                ("other".to_string(), vector(k)),
                ("tokens".to_string(), Value::List(vec![vector(k)])),
            ])
        })
        .collect();
    let tx = db.session().tx().await?;
    tx.bulk_insert_vertices("Doc", rows).await?;
    tx.commit().await?;
    db.flush().await?;
    db.session()
        .run("CREATE INDEX doc_k FOR (d:Doc) ON (d.k)")
        .await?;
    Ok(())
}

fn flat() -> IndexType {
    IndexType::Vector(VectorIndexCfg {
        algorithm: VectorAlgo::Flat,
        metric: VectorMetric::Cosine,
        embedding: None,
    })
}

/// Declares the cosine index on `emb` through `route`; returns its name.
async fn declare(db: &Uni, route: &str) -> (&'static str, Result<(), UniError>) {
    let session = db.session();
    match route {
        "ddl" => (
            "by_ddl",
            session
                .run(
                    "CREATE VECTOR INDEX by_ddl FOR (d:Doc) ON (d.emb) \
                     OPTIONS {type: 'flat', metric: 'cosine'}",
                )
                .await
                .map(drop),
        ),
        "procedure" => (
            "by_call",
            session
                .run(
                    "CALL uni.schema.createIndex('Doc', 'emb', \
                     {type: 'VECTOR', algorithm: 'flat', metric: 'cosine', name: 'by_call'})",
                )
                .await
                .map(drop),
        ),
        _ => (
            "idx_Doc_emb",
            db.schema()
                .label("Doc")
                .index("emb", flat())
                .apply()
                .await
                .map(drop),
        ),
    }
}

/// Each route that declares an index returns the error and records the index
/// `STALE`; searches rank by its metric, and a rebuild builds it.
#[tokio::test(flavor = "multi_thread")]
async fn failed_build_is_reported() -> Result<()> {
    for route in ["ddl", "procedure", "builder"] {
        let db = Uni::in_memory().build().await?;
        populate(&db).await?;
        assert_eq!(nearest(&db).await?, 1, "{route}: premise, L2 without one");

        fail::cfg(SEAM, "return").unwrap();
        let (index, declared) = declare(&db, route).await;
        fail::remove(SEAM);

        let e = declared.expect_err(route).to_string();
        assert!(e.contains(index) && e.contains("STALE"), "{route}: {e}");
        assert!(e.contains("build refused"), "{route}: no cause: {e}");
        let found = statuses(&db).await?;
        assert_eq!(found[index], "STALE", "{route}");
        assert_eq!(found["doc_k"], "ONLINE", "{route}");
        assert!(!artifacts(&db).await?.contains(index), "{route}");
        assert_eq!(nearest(&db).await?, 0, "{route}: the declared metric");

        // The catalog still takes declarations.
        db.schema()
            .label("Doc")
            .property_nullable("later", DataType::Int64)
            .apply()
            .await
            .with_context(|| format!("{route}: a later declaration"))?;

        db.indexes().rebuild("Doc", false).await?;
        assert_eq!(statuses(&db).await?[index], "ONLINE", "{route}");
        assert!(artifacts(&db).await?.contains(index), "{route}");
        assert_eq!(nearest(&db).await?, 0, "{route}: rebuilt");
    }
    Ok(())
}

/// A batch of the schema builder builds every index it declares, whichever of
/// them fails.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_build_does_not_stop_the_batch() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    populate(&db).await?;
    fail::cfg(SEAM, "1*return->off").unwrap();
    let applied = db
        .schema()
        .label("Doc")
        .index("emb", flat())
        .index("other", flat())
        .index("k", IndexType::Scalar(ScalarType::BTree))
        .apply()
        .await;
    fail::remove(SEAM);
    assert!(applied.is_err(), "the refused build is reported");
    one_failed(&db, ["idx_Doc_emb", "idx_Doc_other"]).await?;
    assert_eq!(statuses(&db).await?["idx_Doc_k"], "ONLINE");
    Ok(())
}

/// A rebuild of a label goes on past an index that fails, and reports it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_build_does_not_stop_a_rebuild() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    populate(&db).await?;
    db.schema()
        .label("Doc")
        .index("emb", flat())
        .index("other", flat())
        .apply()
        .await?;
    fail::cfg(SEAM, "1*return->off").unwrap();
    let rebuilt = db.indexes().rebuild("Doc", false).await;
    fail::remove(SEAM);
    assert!(rebuilt.is_err(), "the refused build is reported");
    one_failed(&db, ["idx_Doc_emb", "idx_Doc_other"]).await?;
    Ok(())
}

/// Asserts that one of `indexes` is `STALE`, the other built, and `doc_k` too.
async fn one_failed(db: &Uni, indexes: [&str; 2]) -> Result<()> {
    let found = statuses(db).await?;
    let mut states: Vec<&str> = indexes.iter().map(|name| found[*name].as_str()).collect();
    states.sort_unstable();
    assert_eq!(states, ["ONLINE", "STALE"]);
    assert_eq!(found["doc_k"], "ONLINE");
    let built = artifacts(db).await?;
    assert!(built.contains("doc_k"), "{built:?}");
    for name in indexes {
        if found[name] == "ONLINE" {
            assert!(built.contains(name), "{name}: {built:?}");
        }
    }
    Ok(())
}

/// A MUVERA index fills its column by a rewrite of the table, which drops the
/// label's other indexes. They are built again though its own build is refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_build_restores_the_indexes_its_rewrite_dropped() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    populate(&db).await?;
    assert!(artifacts(&db).await?.contains("doc_k"), "premise");
    fail::cfg(SEAM, "return").unwrap();
    let created = db
        .session()
        .run(
            "CREATE VECTOR INDEX muv FOR (d:Doc) ON (d.tokens) \
             OPTIONS {type: 'muvera', k_sim: 2, reps: 2, d_proj: 2, inner: 'flat'}",
        )
        .await;
    fail::remove(SEAM);
    let e = created.expect_err("the refused build is reported");
    assert!(e.to_string().contains("STALE"), "{e}");
    let found = statuses(&db).await?;
    assert_eq!(found["muv"], "STALE");
    assert_eq!(found["doc_k"], "ONLINE");
    assert!(artifacts(&db).await?.contains("doc_k"));
    Ok(())
}

/// A build that fails at an open too is recorded `FAILED`: the open succeeds,
/// the next one does not repeat it, and an explicit rebuild does.
#[tokio::test(flavor = "multi_thread")]
async fn a_build_failing_at_open_is_not_repeated() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().context("utf8")?;
    let db = Uni::open(path).build().await?;
    populate(&db).await?;
    fail::cfg(SEAM, "return").unwrap();
    let (index, declared) = declare(&db, "ddl").await;
    assert!(declared.is_err());
    assert_eq!(statuses(&db).await?[index], "STALE");
    db.shutdown().await?;

    let db = Uni::open(path).build().await?;
    fail::remove(SEAM);
    assert_eq!(statuses(&db).await?[index], "FAILED");
    assert_eq!(nearest(&db).await?, 0, "the declared metric");
    db.shutdown().await?;

    let db = Uni::open(path).build().await?;
    assert_eq!(statuses(&db).await?[index], "FAILED");
    assert!(!artifacts(&db).await?.contains(index));
    db.indexes().rebuild("Doc", false).await?;
    assert_eq!(statuses(&db).await?[index], "ONLINE");
    assert!(artifacts(&db).await?.contains(index));
    db.shutdown().await?;
    Ok(())
}
