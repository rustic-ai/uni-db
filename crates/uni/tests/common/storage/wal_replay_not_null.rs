// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Committed history in the WAL that lacks a now-required `NOT NULL` value
//! must not wedge the store.
//!
//! WAL replay applies committed mutations as they were written. A record
//! committed before its property was enforced (an older binary, or a commit
//! made before the declaration reached the catalog) lacks the value; once
//! replayed, every flush failed on the non-nullable column ("declared as
//! non-nullable but contains null values"), for good. The open now records
//! each such property nullable (as a `NOT NULL` declared over a populated
//! entity is), relaxes its stored column, and the flush succeeds. The
//! declaration still holds every write made after the open.
//!
//! The records are written into the store's WAL directly, as the older binary
//! would have left them.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(wal_replay_not_null)'

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectStorePath;
use uni_common::Value;
use uni_common::core::id::{Eid, Vid};
use uni_db::{Session, Uni, UniConfig, UniError};
use uni_store::runtime::wal::{Mutation, WriteAheadLog};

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

fn config() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        ..Default::default()
    }
}

#[tokio::test]
async fn wal_replay_not_null_violation_relaxes_and_flushes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf8").to_owned();

    // A store whose `age` and `since` are NOT NULL and whose label and edge
    // tables already exist with those columns non-nullable.
    let (a, b, knows) = {
        let db = Uni::open(&path).config(config()).build().await?;
        let s = db.session();
        run(&s, "CREATE LABEL Person (name STRING, age INT NOT NULL)").await?;
        run(
            &s,
            "CREATE EDGE TYPE KNOWS (since INT NOT NULL) FROM Person TO Person",
        )
        .await?;
        run(
            &s,
            "CREATE (a:Person {name: 'a', age: 1})-[:KNOWS {since: 1}]->(b:Person {name: 'b', age: 2})",
        )
        .await?;
        db.flush().await?;
        assert!(!nullable(&db, "Person", "age") && !nullable(&db, "KNOWS", "since"));
        let id = |name: &str| {
            let s = &s;
            let name = name.to_owned();
            async move {
                Ok::<u64, anyhow::Error>(
                    s.query(&format!(
                        "MATCH (p:Person {{name: '{name}'}}) RETURN id(p) AS v"
                    ))
                    .await?
                    .rows()[0]
                        .get::<i64>("v")? as u64,
                )
            }
        };
        let knows = db
            .schema_manager()
            .schema()
            .edge_type_id_by_name("KNOWS")
            .expect("KNOWS declared");
        (id("a").await?, id("b").await?, knows)
    };

    // Committed records without the required values, as an older binary
    // wrote them, above every mark the store has published.
    {
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let wal = WriteAheadLog::new(store, ObjectStorePath::from("wal"));
        wal.initialize().await?;
        wal.ensure_lsn_above(1_000)?;
        let props = |k: &str, v: Value| -> HashMap<String, Value> {
            [(k.to_owned(), v)].into_iter().collect()
        };
        wal.append(Mutation::InsertVertex {
            vid: Vid::new(10_000),
            properties: props("name", Value::String("z".into())),
            labels: vec!["Person".to_owned()],
            created_at: None,
            updated_at: None,
        })?;
        wal.append(Mutation::InsertEdge {
            src_vid: Vid::new(a),
            dst_vid: Vid::new(b),
            edge_type: knows,
            eid: Eid::new(10_000),
            version: 1_000_000,
            properties: HashMap::new(),
            edge_type_name: Some("KNOWS".to_owned()),
            created_at: None,
            updated_at: None,
        })?;
        wal.flush().await?;
    }

    let db = Uni::open(&path).config(config()).build().await?;
    assert!(
        nullable(&db, "Person", "age"),
        "age recorded nullable at open"
    );
    assert!(
        nullable(&db, "KNOWS", "since"),
        "since recorded nullable at open"
    );
    db.flush().await?;
    let s = db.session();
    assert_eq!(
        count(
            &s,
            "MATCH (p:Person) WHERE p.age IS NULL RETURN count(p) AS c"
        )
        .await?,
        1
    );
    assert_eq!(
        count(
            &s,
            "MATCH ()-[r:KNOWS]->() WHERE r.since IS NULL RETURN count(r) AS c"
        )
        .await?,
        1
    );
    assert_eq!(
        count(&s, "MATCH ()-[r:KNOWS]->() RETURN count(r) AS c").await?,
        2
    );
    // The replayed history is accepted; writes after the open are still
    // held to the declarations.
    assert_not_null_refused(&s).await?;
    drop(s);
    drop(db);

    // The relaxation is durable: the next open reads the same.
    let db = Uni::open(&path).config(config()).build().await?;
    assert!(nullable(&db, "Person", "age") && nullable(&db, "KNOWS", "since"));
    assert_eq!(
        count(&db.session(), "MATCH (p:Person) RETURN count(p) AS c").await?,
        3
    );
    assert_not_null_refused(&db.session()).await?;
    Ok(())
}

/// A new `Person` without `age` and a new `KNOWS` without `since` are
/// refused with `UniError::Constraint`.
async fn assert_not_null_refused(s: &Session) -> Result<()> {
    for (cypher, prop) in [
        ("CREATE (:Person {name: 'new'})", "age"),
        (
            "MATCH (a:Person {name: 'a'}), (b:Person {name: 'b'}) CREATE (a)-[:KNOWS]->(b)",
            "since",
        ),
    ] {
        match run(s, cypher).await {
            Err(UniError::Constraint { message }) => {
                assert!(message.contains(prop), "{cypher}: {message}")
            }
            other => panic!("{cypher}: expected UniError::Constraint, got {other:?}"),
        }
    }
    Ok(())
}
