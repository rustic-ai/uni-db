// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A `NOT NULL` property declared on a label or edge type that already holds
//! rows is relaxed for those rows only, and enforced on every new write.
//!
//! The rows that exist when the property is declared have no value for it,
//! so the stored column stays nullable and they keep reading `null`. Every
//! write after the declaration is held to it, exactly as a `NOT NULL`
//! declared on an empty entity: a created row without the property is
//! refused, and so is an update that leaves a row without it (an old row
//! can be updated once the update supplies the value).
//!
//! Covered: every declaration surface (ALTER, the schema builder, CREATE
//! LABEL / CREATE EDGE TYPE and the `uni.schema.*` procedures over rows
//! written schemaless, `load_schema`), every write path (Cypher, the batch
//! path, the bulk writer with and without constraint validation), schema
//! persistence across a reopen, forks and promote, and the schema
//! introspection.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(not_null_forward)'

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_common::{Properties, Value};
use uni_db::{DataType, PromotePattern, Session, Uni, UniConfig, UniError};

async fn run(s: &Session, cypher: &str) -> std::result::Result<(), UniError> {
    let tx = s.tx().await?;
    tx.execute(cypher).await?;
    tx.commit().await?;
    Ok(())
}

async fn count(s: &Session, cypher: &str) -> Result<i64> {
    Ok(s.query(cypher).await?.rows()[0].get::<i64>("c")?)
}

fn assert_refused<T: std::fmt::Debug>(r: std::result::Result<T, UniError>, prop: &str, how: &str) {
    match r {
        Err(UniError::Constraint { message }) => assert!(
            message.contains(prop),
            "{how}: the message must name `{prop}`: {message}"
        ),
        other => panic!("{how}: expected UniError::Constraint naming `{prop}`, got {other:?}"),
    }
}

fn no_auto_flush() -> UniConfig {
    UniConfig {
        auto_flush_threshold: usize::MAX,
        auto_flush_interval: None,
        ..Default::default()
    }
}

/// A store holding one `Person {name: 'a'}`, declared (`declared`) or
/// written schemaless, flushed or still in L0.
async fn populated_label(declared: bool, flushed: bool) -> Result<(Uni, Session)> {
    let db = Uni::in_memory().config(no_auto_flush()).build().await?;
    let s = db.session();
    if declared {
        run(&s, "CREATE LABEL Person (name STRING)").await?;
    }
    run(&s, "CREATE (:Person {name: 'a'})").await?;
    if flushed {
        db.flush().await?;
    }
    Ok((db, s))
}

/// The contract, on `Person.age` declared NOT NULL over the row `a`.
async fn assert_forward_enforced(db: &Uni, s: &Session, how: &str) -> Result<()> {
    // The existing row keeps no value, and survives a flush.
    db.flush().await?;
    assert_eq!(
        count(
            s,
            "MATCH (p:Person {name: 'a'}) WHERE p.age IS NULL RETURN count(p) AS c"
        )
        .await?,
        1,
        "{how}: the existing row reads null"
    );
    // A new row is held to the declaration.
    assert_refused(
        run(s, "CREATE (:Person {name: 'new'})").await,
        "age",
        &format!("{how}: CREATE without the property"),
    );
    assert_refused(
        run(s, "CREATE (:Person {name: 'new', age: null})").await,
        "age",
        &format!("{how}: CREATE with an explicit null"),
    );
    run(s, "CREATE (:Person {name: 'new', age: 7})").await?;
    // An update must leave the row satisfying it: the old row can be
    // updated once the update supplies the value.
    assert_refused(
        run(s, "MATCH (p:Person {name: 'a'}) SET p.name = 'a2'").await,
        "age",
        &format!("{how}: update of the old row leaving the property null"),
    );
    run(s, "MATCH (p:Person {name: 'a'}) SET p.age = 1").await?;
    assert_refused(
        run(s, "MATCH (p:Person {name: 'new'}) REMOVE p.age").await,
        "age",
        &format!("{how}: REMOVE on a new row"),
    );
    db.flush().await?;
    assert_eq!(
        count(
            s,
            "MATCH (p:Person) WHERE p.age IS NULL RETURN count(p) AS c"
        )
        .await?,
        0,
        "{how}"
    );
    assert_eq!(
        count(s, "MATCH (p:Person) RETURN count(p) AS c").await?,
        2,
        "{how}"
    );
    Ok(())
}

#[tokio::test]
async fn not_null_forward_label_via_alter() -> Result<()> {
    for flushed in [false, true] {
        let (db, s) = populated_label(true, flushed).await?;
        run(&s, "ALTER LABEL Person ADD PROPERTY age INT NOT NULL").await?;
        assert_forward_enforced(&db, &s, &format!("ALTER (flushed: {flushed})")).await?;
    }
    Ok(())
}

#[tokio::test]
async fn not_null_forward_label_via_the_builder() -> Result<()> {
    for flushed in [false, true] {
        let (db, s) = populated_label(true, flushed).await?;
        let apply = || async {
            db.schema()
                .label("Person")
                .property_nullable("name", DataType::String)
                .property("age", DataType::Int)
                .apply()
                .await
        };
        apply().await?;
        // Re-applying the unchanged schema is a no-op.
        apply().await?;
        assert_forward_enforced(&db, &s, &format!("builder (flushed: {flushed})")).await?;
    }
    Ok(())
}

#[tokio::test]
async fn not_null_forward_label_declared_over_schemaless_rows() -> Result<()> {
    for (how, ddl) in [
        (
            "CREATE LABEL",
            "CREATE LABEL Person (name STRING, age INT NOT NULL)",
        ),
        (
            "uni.schema.createLabel",
            r#"CALL uni.schema.createLabel('Person', {
                "properties": {
                    "name": { "type": "STRING", "nullable": true },
                    "age": { "type": "INT", "nullable": false }
                }
            })"#,
        ),
    ] {
        for flushed in [false, true] {
            let (db, s) = populated_label(false, flushed).await?;
            run(&s, ddl).await?;
            assert_forward_enforced(&db, &s, &format!("{how} (flushed: {flushed})")).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn not_null_forward_label_via_load_schema() -> Result<()> {
    let (db, s) = populated_label(true, true).await?;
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
    // Loading the same file again is a no-op.
    db.load_schema(&path).await?;
    // A schema saved from this catalog loads back to the same contract.
    let saved = dir.path().join("saved.json");
    db.save_schema(&saved).await?;
    db.load_schema(&saved).await?;
    assert_forward_enforced(&db, &s, "load_schema").await
}

/// The batch path and the bulk writer refuse a new row without the
/// property; the bulk writer with constraint validation off accepts it, as
/// it accepts a row missing any `NOT NULL` property.
#[tokio::test]
async fn not_null_forward_batch_and_bulk_paths() -> Result<()> {
    let (db, s) = populated_label(true, true).await?;
    run(&s, "ALTER LABEL Person ADD PROPERTY age INT NOT NULL").await?;
    let row = |name: &str| Properties::from([("name".to_string(), Value::from(name))]);

    let tx = s.tx().await?;
    assert_refused(
        tx.bulk_insert_vertices("Person", vec![row("b1")]).await,
        "age",
        "bulk_insert_vertices",
    );
    drop(tx);

    let tx = s.tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    match bulk
        .insert_vertices(
            "Person",
            vec![HashMap::from([("name".to_string(), Value::from("b2"))])],
        )
        .await
    {
        Err(e) => match e.downcast_ref::<UniError>() {
            Some(UniError::Constraint { message }) => {
                assert!(message.contains("age"), "bulk writer: {message}")
            }
            _ => panic!("bulk writer: expected UniError::Constraint, got {e:?}"),
        },
        Ok(_) => panic!("bulk writer: accepted a row without `age`"),
    }
    bulk.abort().await?;
    drop(tx);

    // Validation off: accepted (the stored column is nullable), as for any
    // NOT NULL property with validation off.
    let tx = s.tx().await?;
    let mut bulk = tx.bulk_writer().validate_constraints(false).build()?;
    bulk.insert_vertices(
        "Person",
        vec![HashMap::from([("name".to_string(), Value::from("b3"))])],
    )
    .await?;
    bulk.commit().await?;
    tx.commit().await?;
    db.flush().await?;
    assert_eq!(
        count(
            &s,
            "MATCH (p:Person) WHERE p.age IS NULL RETURN count(p) AS c"
        )
        .await?,
        2,
        "the old row and the unvalidated bulk row"
    );
    Ok(())
}

/// Declares `Person (name, age NOT NULL)` through the builder.
async fn apply_person_age(db: &Uni) -> std::result::Result<(), UniError> {
    db.schema()
        .label("Person")
        .property_nullable("name", DataType::String)
        .property("age", DataType::Int)
        .apply()
        .await
}

/// The declaration survives a reopen: new writes are still held to it, and
/// re-applying the schema after the reopen changes nothing.
#[tokio::test]
async fn not_null_forward_survives_a_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf8").to_owned();
    {
        let db = Uni::open(&path).config(no_auto_flush()).build().await?;
        let s = db.session();
        run(&s, "CREATE LABEL Person (name STRING)").await?;
        run(&s, "CREATE (:Person {name: 'a'})").await?;
        db.flush().await?;
        apply_person_age(&db).await?;
        db.flush().await?;
    }
    let db = Uni::open(&path).config(no_auto_flush()).build().await?;
    apply_person_age(&db).await?;
    let s = db.session();
    assert_forward_enforced(&db, &s, "after a reopen").await
}

/// Edge types follow the same contract.
#[tokio::test]
async fn not_null_forward_edge_type_via_alter() -> Result<()> {
    let db = Uni::in_memory().config(no_auto_flush()).build().await?;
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
    run(&s, "ALTER EDGE TYPE KNOWS ADD PROPERTY since INT NOT NULL").await?;
    let ab = "MATCH (a:Person {name: 'a'}), (b:Person {name: 'b'}) ";
    assert_refused(
        run(&s, &format!("{ab}CREATE (a)-[:KNOWS {{note: 'new'}}]->(b)")).await,
        "since",
        "edge CREATE without the property",
    );
    assert_refused(
        run(
            &s,
            "MATCH ()-[r:KNOWS {note: 'old'}]->() SET r.note = 'old2'",
        )
        .await,
        "since",
        "edge update of the old relationship leaving the property null",
    );
    run(&s, &format!("{ab}CREATE (a)-[:KNOWS {{since: 1}}]->(b)")).await?;
    db.flush().await?;
    assert_eq!(
        count(
            &s,
            "MATCH ()-[r:KNOWS]->() WHERE r.since IS NULL RETURN count(r) AS c"
        )
        .await?,
        1,
        "the old relationship keeps no value"
    );
    Ok(())
}

/// Introspection reports what writes are held to: a property declared NOT
/// NULL is not nullable, whether or not existing rows lack it.
#[tokio::test]
async fn not_null_forward_introspection_reports_the_declaration() -> Result<()> {
    let (db, s) = populated_label(true, true).await?;
    run(&s, "ALTER LABEL Person ADD PROPERTY age INT NOT NULL").await?;
    let info = db.get_label_info("Person").await?.expect("Person");
    let age = info
        .properties
        .iter()
        .find(|p| p.name == "age")
        .expect("age");
    assert!(
        !age.nullable,
        "PropertyInfo.nullable for a declared NOT NULL"
    );
    let rows = s.query("CALL uni.schema.labelInfo('Person')").await?;
    let age_row = rows
        .rows()
        .iter()
        .find(|r| r.get::<String>("property").ok().as_deref() == Some("age"))
        .expect("age row");
    assert!(
        !age_row.get::<bool>("nullable")?,
        "uni.schema.labelInfo nullable for a declared NOT NULL"
    );
    Ok(())
}

/// Forks. A NOT NULL property primary relaxed before the fork was created is
/// enforced on the fork's writes. One primary declares after the fork was
/// created binds primary's writes, not the fork's: the fork did not declare
/// it, and its own rows of the entity (written under the schema it was
/// created with) cannot satisfy it. Promoting such a fork row to primary is
/// refused by primary's check.
#[tokio::test]
async fn not_null_forward_on_forks_and_promote() -> Result<()> {
    // Declared (relaxed) before the fork: the fork is held to it.
    {
        let (_db, s) = populated_label(true, true).await?;
        run(&s, "ALTER LABEL Person ADD PROPERTY age INT NOT NULL").await?;
        let fork = s.fork("before").await?;
        assert_refused(
            run(&fork, "CREATE (:Person {name: 'f'})").await,
            "age",
            "fork write under a declaration it inherited",
        );
        run(&fork, "CREATE (:Person {name: 'f', age: 3})").await?;
    }
    // Declared (relaxed) after the fork.
    let (db, s) = populated_label(true, true).await?;
    {
        let fork = s.fork("after").await?;
        run(&fork, "CREATE (:Person {name: 'early'})").await?;
    }
    run(&s, "ALTER LABEL Person ADD PROPERTY age INT NOT NULL").await?;
    assert_refused(
        run(&s, "CREATE (:Person {name: 'p'})").await,
        "age",
        "primary write after its own declaration",
    );
    let fork = s.fork("after").await?;
    run(&fork, "CREATE (:Person {name: 'late'})").await?;
    fork.flush().await?;
    assert_eq!(
        count(
            &fork,
            "MATCH (p:Person) WHERE p.age IS NULL RETURN count(p) AS c"
        )
        .await?,
        3,
        "the fork's view: primary's old row and both fork rows"
    );
    drop(fork);
    let r = db
        .promote_from_fork("after", &[PromotePattern::label("Person")])
        .await;
    assert_refused(r, "age", "promote of fork rows without the property");
    assert_eq!(
        count(&s, "MATCH (p:Person) RETURN count(p) AS c").await?,
        1,
        "nothing reached primary"
    );
    Ok(())
}
