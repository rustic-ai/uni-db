// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A `NOT NULL` property primary declares after a fork was created must not
//! make the fork's own unflushed rows unflushable.
//!
//! Primary's populated-entity check (`new_property_nullability`) counts
//! primary's rows only. A fork holding schemaless relationships (or vertices)
//! without the property, unflushed, then opens with primary's declaration in
//! its merged view, and its next flush failed with "Column 'since' is
//! declared as non-nullable but contains null values": committed fork
//! history that could never be flushed. The fork's view records such a
//! property nullable, as primary records a `NOT NULL` declared over its own
//! populated entity.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(fork_not_null_declared_after_fork)'

// Rust guideline compliant

use anyhow::Result;
use uni_db::{Session, Uni, UniError};

async fn run(s: &Session, cypher: &str) -> std::result::Result<(), UniError> {
    let tx = s.tx().await?;
    tx.execute(cypher).await?;
    tx.commit().await?;
    Ok(())
}

async fn count(s: &Session, cypher: &str) -> Result<i64> {
    Ok(s.query(cypher).await?.rows()[0].get::<i64>("c")?)
}

fn nullable(db: &Uni, entity: &str, property: &str) -> bool {
    db.schema_manager().schema().properties[entity][property].nullable
}

/// Schemaless relationships on a fork, then primary declares the type.
#[tokio::test]
async fn fork_not_null_declared_after_fork_keeps_fork_edges_flushable() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    run(&s, "CREATE LABEL Person (name STRING)").await?;
    run(&s, "CREATE (:Person {name: 'a'}), (:Person {name: 'b'})").await?;
    s.flush().await?;
    {
        let fork = s.fork("f").await?;
        run(
            &fork,
            "MATCH (a:Person {name: 'a'}), (b:Person {name: 'b'}) \
             CREATE (a)-[:KNOWS {note: 'x'}]->(b)",
        )
        .await?;
        // Left unflushed: the fork's WAL holds it.
    }
    run(
        &s,
        "CREATE EDGE TYPE KNOWS (since INT NOT NULL, note STRING) FROM Person TO Person",
    )
    .await?;
    assert!(
        !nullable(&db, "KNOWS", "since"),
        "control: primary holds no KNOWS, so primary records `since` NOT NULL"
    );

    let fork = s.fork("f").await?;
    fork.flush().await?;
    assert_eq!(
        count(
            &fork,
            "MATCH ()-[r:KNOWS]->() WHERE r.since IS NULL AND r.note = 'x' RETURN count(r) AS c"
        )
        .await?,
        1
    );
    assert!(
        !nullable(&db, "KNOWS", "since"),
        "primary's catalog is unchanged by the fork's view"
    );
    Ok(())
}

/// Schemaless vertices on a fork, then primary declares the label.
#[tokio::test]
async fn fork_not_null_declared_after_fork_keeps_fork_vertices_flushable() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    run(&s, "CREATE (:Seed)").await?;
    s.flush().await?;
    {
        let fork = s.fork("f").await?;
        run(&fork, "CREATE (:Person {name: 'x'})").await?;
    }
    run(&s, "CREATE LABEL Person (name STRING, age INT NOT NULL)").await?;
    assert!(
        !nullable(&db, "Person", "age"),
        "control: primary holds no Person, so primary records `age` NOT NULL"
    );

    let fork = s.fork("f").await?;
    fork.flush().await?;
    assert_eq!(
        count(
            &fork,
            "MATCH (p:Person) WHERE p.age IS NULL AND p.name = 'x' RETURN count(p) AS c"
        )
        .await?,
        1
    );
    Ok(())
}
