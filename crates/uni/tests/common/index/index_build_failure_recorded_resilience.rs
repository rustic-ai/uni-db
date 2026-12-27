// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An index whose build fails after its declaration was published is listed
//! `FAILED`, not `ONLINE`, and a later rebuild brings it online.
//!
//! `SchemaBuilder::apply` and `uni.schema.createIndex` record the index in
//! the catalog and then build it. The build's error was returned, but the
//! index stayed as declared, `ONLINE` with nothing built.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     -E 'test(index_build_failure_recorded_resilience)'

#![cfg(feature = "failpoints")]

// Rust guideline compliant

use anyhow::Result;
use uni_common::core::schema::IndexStatus;
use uni_db::{DataType, IndexType, ScalarType, Uni};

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

/// A label `Item {n}` with one flushed row, so an index build has data.
async fn populated() -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    db.schema()
        .label("Item")
        .property("n", DataType::Int64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Item {n: 1})").await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(db)
}

#[tokio::test]
async fn index_build_failure_recorded_schema_builder() -> Result<()> {
    let db = populated().await?;
    fail::cfg(SEAM, "return").unwrap();
    let result = db
        .schema()
        .label("Item")
        .property("n", DataType::Int64)
        .index("n", IndexType::Scalar(ScalarType::BTree))
        .apply()
        .await;
    fail::remove(SEAM);
    assert!(result.is_err(), "the failed build is reported");
    assert_eq!(status(&db, "idx_Item_n").await?, "FAILED");

    db.indexes().rebuild("Item", false).await?;
    assert_eq!(status(&db, "idx_Item_n").await?, "ONLINE");
    Ok(())
}

#[tokio::test]
async fn index_build_failure_recorded_create_index_procedure() -> Result<()> {
    let db = populated().await?;
    fail::cfg(SEAM, "return").unwrap();
    let result = db
        .session()
        .run("CALL uni.schema.createIndex('Item', 'n', {type: 'BTREE', name: 'item_n'})")
        .await;
    fail::remove(SEAM);
    assert!(result.is_err(), "the failed build is reported");
    assert_eq!(status(&db, "item_n").await?, "FAILED");

    db.indexes().rebuild("Item", false).await?;
    assert_eq!(status(&db, "item_n").await?, "ONLINE");
    Ok(())
}

/// With no index built, a lookup reads the table, whatever the catalog says.
///
/// `Building` and `Stale` hand the predicate to the storage scan, which names
/// the column and not the index.
#[tokio::test]
async fn index_build_failure_recorded_leaves_lookups_right() -> Result<()> {
    let db = populated().await?;
    fail::cfg(SEAM, "return").unwrap();
    let result = db
        .schema()
        .label("Item")
        .property("n", DataType::Int64)
        .index("n", IndexType::Scalar(ScalarType::BTree))
        .apply()
        .await;
    fail::remove(SEAM);
    assert!(result.is_err(), "nothing was built");
    for status in [
        IndexStatus::Failed,
        IndexStatus::Building,
        IndexStatus::Stale,
    ] {
        db.schema_manager()
            .update_index_metadata("idx_Item_n", |m| m.status = status.clone())?;
        for (predicate, matches) in [("n.n = 1", 1), ("n.n = 2", 0), ("n.n > 0", 1)] {
            let q = format!("MATCH (n:Item) WHERE {predicate} RETURN count(*) AS c");
            let count = db.session().query(&q).await?.rows()[0].get::<i64>("c")?;
            assert_eq!(count, matches, "{status:?}: {predicate}");
        }
    }
    Ok(())
}
