// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Edge-type `NOT NULL` properties are enforced exactly as label ones are.
//!
//! - A property declared `NOT NULL` on an edge type (the default of
//!   `SchemaBuilder::property`) is refused missing or null on every write
//!   path: Cypher CREATE, MERGE (and its ON CREATE / ON MATCH SET), SET,
//!   REMOVE, `SET r = {..}`, COPY FROM, `Transaction::bulk_insert_edges`, the
//!   bulk writer, forks and promote, and a transaction open across the
//!   declaration is held to it at commit.
//! - A `NOT NULL` property declared on an edge type that already holds
//!   relationships (ALTER, the builder, `load_schema`, CREATE EDGE TYPE and
//!   `uni.schema.createEdgeType` over schemaless relationships) is stored
//!   nullable, as for a populated label, and enforced on every later write.
//! - Violations are the typed `UniError::Constraint`.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(edge_not_null)'

// Rust guideline compliant

use std::collections::HashMap;
use std::io::Write as _;

use anyhow::Result;
use uni_common::core::id::Vid;
use uni_common::{Properties, Value};
use uni_db::{DataType, PromotePattern, Session, Uni, UniConfig, UniError};

/// Persons `a`, `b` and a `KNOWS` edge type with `since INT NOT NULL`,
/// `note STRING`.
async fn setup() -> Result<(Uni, Session)> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    run(&s, "CREATE LABEL Person (name STRING)").await?;
    run(
        &s,
        "CREATE EDGE TYPE KNOWS (since INT NOT NULL, note STRING) FROM Person TO Person",
    )
    .await?;
    run(&s, "CREATE (:Person {name: 'a'}), (:Person {name: 'b'})").await?;
    Ok((db, s))
}

async fn run(s: &Session, cypher: &str) -> std::result::Result<(), UniError> {
    let tx = s.tx().await?;
    tx.execute(cypher).await?;
    tx.commit().await?;
    Ok(())
}

fn assert_constraint<T: std::fmt::Debug>(r: std::result::Result<T, UniError>, path: &str) {
    match r {
        Err(UniError::Constraint { message }) => {
            assert!(
                message.contains("since"),
                "{path}: the message must name the property: {message}"
            );
        }
        other => panic!("{path}: expected UniError::Constraint, got {other:?}"),
    }
}

async fn count(s: &Session, cypher: &str) -> Result<i64> {
    Ok(s.query(cypher).await?.rows()[0].get::<i64>("c")?)
}

async fn knows_count(s: &Session) -> Result<i64> {
    count(s, "MATCH ()-[r:KNOWS]->() RETURN count(r) AS c").await
}

async fn vid(s: &Session, name: &str) -> Result<Vid> {
    let rows = s
        .query(&format!(
            "MATCH (p:Person {{name: '{name}'}}) RETURN id(p) AS id"
        ))
        .await?;
    Ok(Vid::new(rows.rows()[0].get::<i64>("id")? as u64))
}

fn nullable(db: &Uni, entity: &str, property: &str) -> bool {
    db.schema_manager().schema().properties[entity][property].nullable
}

const AB: &str = "MATCH (a:Person {name: 'a'}), (b:Person {name: 'b'}) ";

// ---------------------------------------------------------------------------
// Every write path
// ---------------------------------------------------------------------------

#[tokio::test]
async fn edge_not_null_holds_on_cypher_create() -> Result<()> {
    let (db, s) = setup().await?;
    assert_constraint(
        run(&s, &format!("{AB}CREATE (a)-[:KNOWS {{note: 'x'}}]->(b)")).await,
        "CREATE without the property",
    );
    assert_constraint(
        run(&s, &format!("{AB}CREATE (a)-[:KNOWS {{since: null}}]->(b)")).await,
        "CREATE with an explicit null",
    );
    assert_constraint(
        run(&s, &format!("{AB}CREATE (a)-[:KNOWS]->(b)")).await,
        "CREATE with no properties",
    );
    assert_eq!(knows_count(&s).await?, 0);
    run(&s, &format!("{AB}CREATE (a)-[:KNOWS {{since: 1}}]->(b)")).await?;
    // The accepted edge flushes: nothing in L0 breaks the non-nullable column.
    db.flush().await?;
    assert_eq!(knows_count(&s).await?, 1);
    Ok(())
}

#[tokio::test]
async fn edge_not_null_holds_on_merge() -> Result<()> {
    let (_db, s) = setup().await?;
    assert_constraint(
        run(&s, &format!("{AB}MERGE (a)-[:KNOWS {{note: 'x'}}]->(b)")).await,
        "MERGE creating without the property",
    );
    assert_constraint(
        run(
            &s,
            &format!("{AB}MERGE (a)-[r:KNOWS {{note: 'x'}}]->(b) ON CREATE SET r.since = null"),
        )
        .await,
        "MERGE ON CREATE SET null",
    );
    assert_eq!(knows_count(&s).await?, 0);
    // ON CREATE SET supplies the property to the relationship being created.
    run(
        &s,
        &format!("{AB}MERGE (a)-[r:KNOWS {{note: 'x'}}]->(b) ON CREATE SET r.since = 7"),
    )
    .await?;
    assert_eq!(
        count(&s, "MATCH ()-[r:KNOWS]->() RETURN r.since AS c").await?,
        7
    );
    assert_constraint(
        run(
            &s,
            &format!("{AB}MERGE (a)-[r:KNOWS {{note: 'x'}}]->(b) ON MATCH SET r.since = null"),
        )
        .await,
        "MERGE ON MATCH SET null",
    );
    assert_eq!(
        count(&s, "MATCH ()-[r:KNOWS]->() RETURN r.since AS c").await?,
        7
    );
    Ok(())
}

#[tokio::test]
async fn edge_not_null_holds_on_set_and_remove() -> Result<()> {
    let (db, s) = setup().await?;
    run(
        &s,
        &format!("{AB}CREATE (a)-[:KNOWS {{since: 2020, note: 'n'}}]->(b)"),
    )
    .await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        assert_constraint(
            run(&s, "MATCH ()-[r:KNOWS]->() SET r.since = null").await,
            "SET to null",
        );
        assert_constraint(
            run(&s, "MATCH ()-[r:KNOWS]->() REMOVE r.since").await,
            "REMOVE",
        );
        assert_constraint(
            run(&s, "MATCH ()-[r:KNOWS]->() SET r = {note: 'gone'}").await,
            "SET = map without the property",
        );
        // Setting another property keeps the stored value.
        run(&s, "MATCH ()-[r:KNOWS]->() SET r.note = 'kept'").await?;
        assert_eq!(
            count(&s, "MATCH ()-[r:KNOWS]->() RETURN r.since AS c").await?,
            2020
        );
    }
    Ok(())
}

#[tokio::test]
async fn edge_not_null_holds_on_bulk_insert_edges() -> Result<()> {
    let (_db, s) = setup().await?;
    let (a, b) = (vid(&s, "a").await?, vid(&s, "b").await?);
    let tx = s.tx().await?;
    let r = tx
        .bulk_insert_edges(
            "KNOWS",
            vec![(
                a,
                b,
                Properties::from([("note".to_string(), Value::from("x"))]),
            )],
        )
        .await;
    assert_constraint(r, "bulk_insert_edges");
    drop(tx);
    assert_eq!(knows_count(&s).await?, 0);
    Ok(())
}

#[tokio::test]
async fn edge_not_null_holds_on_the_bulk_writer() -> Result<()> {
    let (_db, s) = setup().await?;
    let (a, b) = (vid(&s, "a").await?, vid(&s, "b").await?);
    let edge = |props: &[(&str, Value)]| {
        uni_bulk::EdgeData::new(
            a,
            b,
            props
                .iter()
                .map(|(k, v)| ((*k).to_string(), v.clone()))
                .collect::<HashMap<_, _>>(),
        )
    };
    for (what, edges) in [
        ("missing", vec![edge(&[("note", Value::from("n"))])]),
        (
            "null in the second row",
            vec![
                edge(&[("since", Value::Int(1))]),
                edge(&[("since", Value::Null)]),
            ],
        ),
    ] {
        let tx = s.tx().await?;
        let mut bulk = tx.bulk_writer().build()?;
        match bulk.insert_edges("KNOWS", edges).await {
            Err(e) => match e.downcast_ref::<UniError>() {
                Some(UniError::Constraint { message }) => {
                    assert!(message.contains("since"), "bulk writer {what}: {message}")
                }
                _ => panic!("bulk writer {what}: expected UniError::Constraint, got {e:?}"),
            },
            Ok(_) => panic!("bulk writer {what}: accepted an edge without `since`"),
        }
        bulk.abort().await?;
        drop(tx);
    }
    assert_eq!(knows_count(&s).await?, 0);
    Ok(())
}

#[tokio::test]
async fn edge_not_null_holds_on_copy_from() -> Result<()> {
    let (_db, s) = setup().await?;
    let dir = tempfile::tempdir()?;
    let csv = dir.path().join("knows.csv");
    {
        let mut f = std::fs::File::create(&csv)?;
        writeln!(f, "src,dst,note")?;
        writeln!(
            f,
            "{},{},x",
            vid(&s, "a").await?.as_u64(),
            vid(&s, "b").await?.as_u64()
        )?;
    }
    assert_constraint(
        run(
            &s,
            &format!("COPY KNOWS FROM '{}'", crate::paths::slashed(&csv)),
        )
        .await,
        "COPY FROM",
    );
    assert_eq!(knows_count(&s).await?, 0);
    Ok(())
}

#[tokio::test]
async fn edge_not_null_holds_on_a_fork() -> Result<()> {
    let (_db, s) = setup().await?;
    let fork = s.fork("f").await?;
    assert_constraint(
        run(
            &fork,
            &format!("{AB}CREATE (a)-[:KNOWS {{note: 'x'}}]->(b)"),
        )
        .await,
        "CREATE on a fork",
    );
    run(&fork, &format!("{AB}CREATE (a)-[:KNOWS {{since: 1}}]->(b)")).await?;
    assert_eq!(knows_count(&fork).await?, 1);
    Ok(())
}

/// A fork wrote a relationship of a type undeclared on both sides; primary
/// then declared the type with a `NOT NULL` property while holding no
/// relationship of it. Promoting writes through primary, which refuses the
/// relationship, and nothing reaches primary.
#[tokio::test]
async fn edge_not_null_holds_on_promote() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    run(&s, "CREATE LABEL Person (name STRING)").await?;
    run(&s, "CREATE (:Person {name: 'a'}), (:Person {name: 'b'})").await?;
    {
        let fork = s.fork("f").await?;
        run(
            &fork,
            &format!("{AB}CREATE (a)-[:KNOWS {{note: 'x'}}]->(b)"),
        )
        .await?;
        // Flushed into the fork's branch before primary declares the type.
        fork.flush().await?;
    }
    run(
        &s,
        "CREATE EDGE TYPE KNOWS (since INT NOT NULL, note STRING) FROM Person TO Person",
    )
    .await?;
    assert!(!nullable(&db, "KNOWS", "since"), "primary holds no KNOWS");
    let r = db
        .promote_from_fork("f", &[PromotePattern::edge_type("KNOWS")])
        .await;
    assert_constraint(r, "promote_from_fork");
    assert_eq!(knows_count(&s).await?, 0);
    Ok(())
}

/// A transaction that wrote a relationship before a `NOT NULL` property was
/// added to its (then empty) edge type is held to it at commit.
#[tokio::test]
async fn edge_not_null_holds_for_a_transaction_open_across_the_declaration() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    run(&s, "CREATE LABEL Person (name STRING)").await?;
    run(
        &s,
        "CREATE EDGE TYPE KNOWS (note STRING) FROM Person TO Person",
    )
    .await?;
    run(&s, "CREATE (:Person {name: 'a'}), (:Person {name: 'b'})").await?;
    let other = db.session();
    let tx = other.tx().await?;
    tx.execute(&format!("{AB}CREATE (a)-[:KNOWS {{note: 'x'}}]->(b)"))
        .await?;
    run(&s, "ALTER EDGE TYPE KNOWS ADD PROPERTY since INT NOT NULL").await?;
    assert!(!nullable(&db, "KNOWS", "since"), "no committed KNOWS yet");
    assert_constraint(tx.commit().await, "commit after the declaration");
    assert_eq!(knows_count(&s).await?, 0);
    Ok(())
}

/// `SchemaBuilder::property` declares `NOT NULL`, on edge types as on labels;
/// `property_nullable` declares an optional property.
#[tokio::test]
async fn edge_not_null_from_the_schema_builder_default() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Person")
        .property("name", DataType::String)
        .edge_type("KNOWS", &["Person"], &["Person"])
        .property("since", DataType::Int)
        .property_nullable("note", DataType::String)
        .apply()
        .await?;
    let s = db.session();
    run(&s, "CREATE (:Person {name: 'a'}), (:Person {name: 'b'})").await?;
    assert_constraint(
        run(&s, &format!("{AB}CREATE (a)-[:KNOWS {{note: 'x'}}]->(b)")).await,
        "builder-declared NOT NULL",
    );
    run(&s, &format!("{AB}CREATE (a)-[:KNOWS {{since: 3}}]->(b)")).await?;
    assert_eq!(knows_count(&s).await?, 1);
    Ok(())
}

/// A `DEFAULT` fills a missing `NOT NULL` property on create.
#[tokio::test]
async fn edge_not_null_is_satisfied_by_a_default() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    run(&s, "CREATE LABEL Person (name STRING)").await?;
    run(
        &s,
        "CREATE EDGE TYPE KNOWS (since INT NOT NULL DEFAULT 5) FROM Person TO Person",
    )
    .await?;
    run(&s, "CREATE (:Person {name: 'a'}), (:Person {name: 'b'})").await?;
    run(&s, &format!("{AB}CREATE (a)-[:KNOWS]->(b)")).await?;
    let (a, b) = (vid(&s, "a").await?, vid(&s, "b").await?);
    let tx = s.tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    bulk.insert_edges("KNOWS", vec![uni_bulk::EdgeData::new(a, b, HashMap::new())])
        .await?;
    bulk.commit().await?;
    tx.commit().await?;
    assert_eq!(
        count(&s, "MATCH ()-[r:KNOWS]->() RETURN sum(r.since) AS c").await?,
        10
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// A NOT NULL property declared on a populated edge type is recorded nullable
// ---------------------------------------------------------------------------

/// A store with `KNOWS (note STRING)` holding one relationship, still in L0
/// or flushed.
async fn populated(flushed: bool) -> Result<(Uni, Session)> {
    let db = Uni::in_memory()
        .config(UniConfig {
            auto_flush_threshold: usize::MAX,
            auto_flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    let s = db.session();
    run(&s, "CREATE LABEL Person (name STRING)").await?;
    run(
        &s,
        "CREATE EDGE TYPE KNOWS (note STRING) FROM Person TO Person",
    )
    .await?;
    run(
        &s,
        "CREATE (:Person {name: 'a'})-[:KNOWS {note: 'old'}]->(:Person {name: 'b'})",
    )
    .await?;
    if flushed {
        db.flush().await?;
    }
    Ok((db, s))
}

/// The stored property is nullable, the old relationship survives a flush
/// and reads `null`, and a new relationship is held to the declaration.
async fn assert_relaxed(db: &Uni, s: &Session, how: &str) -> Result<()> {
    assert!(
        nullable(db, "KNOWS", "since"),
        "{how}: relationships without `since` exist; must be recorded nullable"
    );
    db.flush().await?;
    assert_eq!(
        count(
            s,
            "MATCH ()-[r:KNOWS]->() WHERE r.since IS NULL RETURN count(r) AS c"
        )
        .await?,
        1,
        "{how}"
    );
    assert_constraint(
        run(s, &format!("{AB}CREATE (a)-[:KNOWS {{note: 'new'}}]->(b)")).await,
        &format!("{how}: a new relationship without the property"),
    );
    run(s, &format!("{AB}CREATE (a)-[:KNOWS {{since: 1}}]->(b)")).await?;
    Ok(())
}

#[tokio::test]
async fn edge_not_null_on_a_populated_edge_type_via_alter() -> Result<()> {
    for flushed in [false, true] {
        let (db, s) = populated(flushed).await?;
        run(&s, "ALTER EDGE TYPE KNOWS ADD PROPERTY since INT NOT NULL").await?;
        assert_relaxed(&db, &s, &format!("ALTER (flushed: {flushed})")).await?;
    }
    Ok(())
}

#[tokio::test]
async fn edge_not_null_on_a_populated_edge_type_via_the_builder() -> Result<()> {
    for flushed in [false, true] {
        let (db, s) = populated(flushed).await?;
        let apply = || async {
            db.schema()
                .edge_type("KNOWS", &["Person"], &["Person"])
                .property_nullable("note", DataType::String)
                .property("since", DataType::Int)
                .apply()
                .await
        };
        apply().await?;
        // Re-applying the unchanged schema is a no-op over the value recorded.
        apply().await?;
        assert_relaxed(&db, &s, &format!("builder (flushed: {flushed})")).await?;
    }
    Ok(())
}

#[tokio::test]
async fn edge_not_null_on_a_populated_edge_type_via_load_schema() -> Result<()> {
    for flushed in [false, true] {
        let (db, s) = populated(flushed).await?;
        let mut schema = (*db.schema().current()).clone();
        let mut since = schema.properties["KNOWS"]["note"].clone();
        since.r#type = uni_common::core::schema::DataType::Int64;
        since.nullable = false;
        schema
            .properties
            .get_mut("KNOWS")
            .expect("KNOWS")
            .insert("since".to_string(), since);
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("schema.json");
        std::fs::write(&path, serde_json::to_string(&schema)?)?;
        db.load_schema(&path).await?;
        // Loading the same file again keeps the recorded value.
        db.load_schema(&path).await?;
        assert_relaxed(&db, &s, &format!("load_schema (flushed: {flushed})")).await?;
    }
    Ok(())
}

/// A label gains the same treatment through `load_schema`, which was the one
/// declaration surface that recorded `NOT NULL` over existing rows.
#[tokio::test]
async fn not_null_on_a_populated_label_via_load_schema_is_recorded_nullable() -> Result<()> {
    let (db, s) = populated(true).await?;
    let mut schema = (*db.schema().current()).clone();
    let mut age = schema.properties["Person"]["name"].clone();
    age.r#type = uni_common::core::schema::DataType::Int64;
    age.nullable = false;
    schema
        .properties
        .get_mut("Person")
        .expect("Person")
        .insert("age".to_string(), age);
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("schema.json");
    std::fs::write(&path, serde_json::to_string(&schema)?)?;
    db.load_schema(&path).await?;
    assert!(nullable(&db, "Person", "age"));
    // Enforced on new writes.
    match run(&s, "CREATE (:Person {name: 'c'})").await {
        Err(UniError::Constraint { message }) => assert!(message.contains("age"), "{message}"),
        other => panic!("a new Person without `age`: expected Constraint, got {other:?}"),
    }
    run(&s, "CREATE (:Person {name: 'c', age: 3})").await?;
    db.flush().await?;
    assert_eq!(
        count(
            &s,
            "MATCH (p:Person) WHERE p.age IS NULL RETURN count(p) AS c"
        )
        .await?,
        2
    );
    Ok(())
}

/// CREATE EDGE TYPE and `uni.schema.createEdgeType` over relationships
/// written schemaless under the type's name.
#[tokio::test]
async fn edge_not_null_on_an_edge_type_declared_over_schemaless_relationships() -> Result<()> {
    for (how, ddl) in [
        (
            "CREATE EDGE TYPE",
            "CREATE EDGE TYPE KNOWS (since INT NOT NULL, note STRING) FROM Person TO Person",
        ),
        (
            "uni.schema.createEdgeType",
            r#"CALL uni.schema.createEdgeType('KNOWS', ['Person'], ['Person'], {
                "properties": {
                    "since": { "type": "INT", "nullable": false },
                    "note": { "type": "STRING", "nullable": true }
                }
            })"#,
        ),
    ] {
        for flushed in [false, true] {
            let db = Uni::in_memory().build().await?;
            let s = db.session();
            run(&s, "CREATE LABEL Person (name STRING)").await?;
            run(
                &s,
                "CREATE (:Person {name: 'a'})-[:KNOWS {note: 'old'}]->(:Person {name: 'b'})",
            )
            .await?;
            if flushed {
                db.flush().await?;
            }
            run(&s, ddl).await?;
            assert_relaxed(&db, &s, &format!("{how} (flushed: {flushed})")).await?;
        }
    }
    Ok(())
}

/// On an edge type with no relationship yet, ALTER records `NOT NULL` and it
/// is enforced.
#[tokio::test]
async fn edge_not_null_on_an_empty_edge_type_via_alter_is_enforced() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    run(&s, "CREATE LABEL Person (name STRING)").await?;
    run(
        &s,
        "CREATE EDGE TYPE KNOWS (note STRING) FROM Person TO Person",
    )
    .await?;
    run(&s, "CREATE (:Person {name: 'a'}), (:Person {name: 'b'})").await?;
    run(&s, "ALTER EDGE TYPE KNOWS ADD PROPERTY since INT NOT NULL").await?;
    assert!(!nullable(&db, "KNOWS", "since"));
    assert_constraint(
        run(&s, &format!("{AB}CREATE (a)-[:KNOWS {{note: 'x'}}]->(b)")).await,
        "CREATE after ALTER on an empty edge type",
    );
    Ok(())
}
