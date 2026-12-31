// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The constraint contract: a declared constraint is enforced on every path a
//! row can take, and a declaration its data already breaks is refused.
//!
//! - Edge-type EXISTS / CHECK constraints hold on Cypher CREATE, MERGE, SET,
//!   REMOVE, `bulk_insert_edges`, the bulk writer, COPY FROM, forks and
//!   promote, as label constraints do.
//! - `CREATE CONSTRAINT` (Cypher, `uni.schema.*`, the schema builder,
//!   `load_schema`) refuses rows that already violate it, flushed or not,
//!   and leaves the catalog untouched when it does.
//! - A transaction open across a declaration is held to it at commit.
//! - `UNIQUE` in `CREATE EDGE TYPE` and `ALTER ... ADD PROPERTY` is enforced.
//! - `IF NOT EXISTS` / `IF EXISTS` are honoured and unnamed constraints get
//!   distinct derived names.
//! - Violations are the typed `UniError::Constraint`.

use std::collections::HashMap;
use std::io::Write as _;

use anyhow::Result;
use uni_common::core::id::Vid;
use uni_common::{Properties, Value};
use uni_db::{DataType, PromotePattern, Session, Uni, UniError};

/// Persons `a`, `b`, `c` and a `KNOWS` edge type with `since INT, note STRING`.
async fn setup() -> Result<(Uni, Session)> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    let tx = s.tx().await?;
    tx.execute("CREATE LABEL Person (name STRING, email STRING, age INT)")
        .await?;
    tx.execute("CREATE EDGE TYPE KNOWS (since INT, note STRING) FROM Person TO Person")
        .await?;
    tx.execute("CREATE (:Person {name: 'a'}), (:Person {name: 'b'}), (:Person {name: 'c'})")
        .await?;
    tx.commit().await?;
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
            assert!(!message.is_empty(), "{path}: empty message");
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

async fn constraint_names(db: &Uni) -> Vec<String> {
    let mut names: Vec<String> = db
        .schema()
        .current()
        .constraints
        .iter()
        .map(|c| c.name.clone())
        .collect();
    names.sort();
    names
}

async fn vid(s: &Session, name: &str) -> Result<Vid> {
    let rows = s
        .query(&format!(
            "MATCH (p:Person {{name: '{name}'}}) RETURN id(p) AS id"
        ))
        .await?;
    Ok(Vid::new(rows.rows()[0].get::<i64>("id")? as u64))
}

const ADD_EDGE: &str = "MATCH (a:Person {name: 'a'}), (b:Person {name: 'b'}) ";

// ---------------------------------------------------------------------------
// Edge EXISTS / CHECK on every write path
// ---------------------------------------------------------------------------

async fn with_edge_exists_and_check() -> Result<(Uni, Session)> {
    let (db, s) = setup().await?;
    run(
        &s,
        "CREATE CONSTRAINT knows_since ON ()-[r:KNOWS]-() ASSERT EXISTS(r.since)",
    )
    .await?;
    run(
        &s,
        "CREATE CONSTRAINT knows_since_pos ON ()-[r:KNOWS]-() ASSERT r.since >= 0",
    )
    .await?;
    Ok((db, s))
}

#[tokio::test]
async fn edge_exists_and_check_hold_on_cypher_create_and_merge() -> Result<()> {
    let (_db, s) = with_edge_exists_and_check().await?;
    assert_constraint(
        run(
            &s,
            &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{note: 'x'}}]->(b)"),
        )
        .await,
        "CREATE without the EXISTS property",
    );
    assert_constraint(
        run(
            &s,
            &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{since: -1}}]->(b)"),
        )
        .await,
        "CREATE failing the CHECK",
    );
    assert_constraint(
        run(
            &s,
            &format!("{ADD_EDGE}MERGE (a)-[:KNOWS {{note: 'm'}}]->(b)"),
        )
        .await,
        "MERGE creating an edge without the EXISTS property",
    );
    assert_eq!(knows_count(&s).await?, 0);
    run(
        &s,
        &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{since: 2020}}]->(b)"),
    )
    .await?;
    assert_eq!(knows_count(&s).await?, 1);
    Ok(())
}

#[tokio::test]
async fn edge_exists_and_check_hold_on_set_and_remove() -> Result<()> {
    let (db, s) = with_edge_exists_and_check().await?;
    run(
        &s,
        &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{since: 2020}}]->(b)"),
    )
    .await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        assert_constraint(
            run(&s, "MATCH ()-[r:KNOWS]->() SET r.since = -5").await,
            "SET failing the CHECK",
        );
        assert_constraint(
            run(&s, "MATCH ()-[r:KNOWS]->() REMOVE r.since").await,
            "REMOVE of the EXISTS property",
        );
        assert_constraint(
            run(&s, "MATCH ()-[r:KNOWS]->() SET r = {note: 'gone'}").await,
            "SET = map dropping the EXISTS property",
        );
        assert_eq!(
            count(&s, "MATCH ()-[r:KNOWS]->() RETURN r.since AS c").await?,
            2020
        );
    }
    Ok(())
}

#[tokio::test]
async fn edge_exists_holds_on_bulk_insert_edges() -> Result<()> {
    let (_db, s) = with_edge_exists_and_check().await?;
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
async fn edge_constraints_hold_on_the_bulk_writer() -> Result<()> {
    let (_db, s) = with_edge_exists_and_check().await?;
    run(
        &s,
        "CREATE CONSTRAINT knows_note ON ()-[r:KNOWS]-() ASSERT r.note IS UNIQUE",
    )
    .await?;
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
    let cases: Vec<(&str, Vec<uni_bulk::EdgeData>)> = vec![
        ("EXISTS", vec![edge(&[("note", Value::from("n"))])]),
        (
            "CHECK",
            vec![edge(&[
                ("since", Value::Int(-1)),
                ("note", Value::from("n")),
            ])],
        ),
        (
            "UNIQUE within the batch",
            vec![
                edge(&[("since", Value::Int(1)), ("note", Value::from("dup"))]),
                edge(&[("since", Value::Int(2)), ("note", Value::from("dup"))]),
            ],
        ),
    ];
    for (what, edges) in cases {
        let tx = s.tx().await?;
        let mut bulk = tx.bulk_writer().build()?;
        let r = bulk.insert_edges("KNOWS", edges).await;
        match r {
            Err(e) => assert!(
                matches!(
                    e.downcast_ref::<UniError>(),
                    Some(UniError::Constraint { .. })
                ),
                "bulk writer {what}: expected UniError::Constraint, got {e:?}"
            ),
            Ok(_) => panic!("bulk writer {what}: accepted a violating edge"),
        }
        bulk.abort().await?;
        drop(tx);
    }
    // A key already committed through Cypher.
    run(
        &s,
        &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{since: 1, note: 'taken'}}]->(b)"),
    )
    .await?;
    let tx = s.tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    let r = bulk
        .insert_edges(
            "KNOWS",
            vec![edge(&[
                ("since", Value::Int(3)),
                ("note", Value::from("taken")),
            ])],
        )
        .await;
    assert!(r.is_err(), "bulk writer UNIQUE against a committed edge");
    bulk.abort().await?;
    drop(tx);
    assert_eq!(knows_count(&s).await?, 1);
    Ok(())
}

#[tokio::test]
async fn edge_exists_holds_on_copy_from() -> Result<()> {
    let (_db, s) = with_edge_exists_and_check().await?;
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
async fn edge_exists_holds_on_a_fork() -> Result<()> {
    let (_db, s) = with_edge_exists_and_check().await?;
    let fork = s.fork("f").await?;
    assert_constraint(
        run(
            &fork,
            &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{note: 'x'}}]->(b)"),
        )
        .await,
        "CREATE on a fork",
    );
    run(
        &fork,
        &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{since: 1}}]->(b)"),
    )
    .await?;
    assert_eq!(knows_count(&fork).await?, 1);
    Ok(())
}

/// A fork wrote an edge before primary declared the constraint; promoting it
/// writes through primary, which refuses it, and nothing reaches primary.
#[tokio::test]
async fn promote_is_held_to_primary_constraints() -> Result<()> {
    let (db, s) = setup().await?;
    {
        let fork = s.fork("f").await?;
        run(
            &fork,
            &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{note: 'x'}}]->(b)"),
        )
        .await?;
    }
    run(
        &s,
        "CREATE CONSTRAINT knows_since ON ()-[r:KNOWS]-() ASSERT EXISTS(r.since)",
    )
    .await?;
    let r = db
        .promote_from_fork("f", &[PromotePattern::edge_type("KNOWS")])
        .await;
    assert_constraint(r, "promote_from_fork");
    assert_eq!(knows_count(&s).await?, 0);
    Ok(())
}

/// Constraint DDL on a forked session is refused before anything changes.
#[tokio::test]
async fn constraint_ddl_on_a_fork_is_refused() -> Result<()> {
    let (db, s) = setup().await?;
    let fork = s.fork("f").await?;
    let r = run(
        &fork,
        "CREATE CONSTRAINT p ON (n:Person) ASSERT EXISTS(n.name)",
    )
    .await;
    assert!(
        matches!(&r, Err(e) if e.to_string().contains("forked session")),
        "{r:?}"
    );
    assert!(constraint_names(&db).await.is_empty());
    Ok(())
}

// ---------------------------------------------------------------------------
// Declarations over violating rows
// ---------------------------------------------------------------------------

/// Each declaration kind is refused over rows that break it, flushed or still
/// in L0, and the catalog is left as it was.
#[tokio::test]
async fn create_constraint_refuses_violating_rows() -> Result<()> {
    for flushed in [false, true] {
        let (db, s) = setup().await?;
        run(
            &s,
            "MATCH (p:Person) WHERE p.name IN ['a', 'b'] SET p.email = 'same', p.age = 5",
        )
        .await?;
        run(
            &s,
            &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{since: -1, note: 'n'}}]->(b), (b)-[:KNOWS {{note: 'n'}}]->(a)"),
        )
        .await?;
        if flushed {
            db.flush().await?;
        }
        for ddl in [
            "CREATE CONSTRAINT c ON (p:Person) ASSERT p.email IS UNIQUE",
            "CREATE CONSTRAINT c ON (p:Person) ASSERT (email, age) IS NODE KEY",
            "CREATE CONSTRAINT c ON (p:Person) ASSERT EXISTS(p.email)",
            "CREATE CONSTRAINT c ON (p:Person) ASSERT p.age > 10",
            "CREATE CONSTRAINT c ON ()-[r:KNOWS]-() ASSERT r.note IS UNIQUE",
            "CREATE CONSTRAINT c ON ()-[r:KNOWS]-() ASSERT EXISTS(r.since)",
            "CREATE CONSTRAINT c ON ()-[r:KNOWS]-() ASSERT r.since >= 0",
        ] {
            let r = run(&s, ddl).await;
            assert_constraint(r, &format!("{ddl} (flushed: {flushed})"));
            assert!(
                constraint_names(&db).await.is_empty(),
                "{ddl}: a refused declaration left a constraint"
            );
        }
        // The rows still hold, and writes are not held to a refused rule.
        run(&s, "CREATE (:Person {name: 'd', email: 'same'})").await?;
    }
    Ok(())
}

/// The refusal names the offending rows.
#[tokio::test]
async fn create_constraint_refusal_names_the_duplicates() -> Result<()> {
    let (_db, s) = setup().await?;
    run(
        &s,
        "MATCH (p:Person) WHERE p.name IN ['a', 'b'] SET p.email = 'same@x'",
    )
    .await?;
    let r = run(
        &s,
        "CREATE CONSTRAINT c ON (p:Person) ASSERT p.email IS UNIQUE",
    )
    .await;
    match r {
        Err(UniError::Constraint { message }) => {
            assert!(message.contains("'c'"), "{message}");
            assert!(message.contains("same@x"), "{message}");
            assert!(message.contains("vertices"), "{message}");
        }
        other => panic!("{other:?}"),
    }
    Ok(())
}

#[tokio::test]
async fn procedure_create_constraint_refuses_violating_rows_and_supports_edges() -> Result<()> {
    let (db, s) = setup().await?;
    run(
        &s,
        "MATCH (p:Person) WHERE p.name IN ['a', 'b'] SET p.email = 'same'",
    )
    .await?;
    assert_constraint(
        run(
            &s,
            "CALL uni.schema.createConstraint('Person', 'UNIQUE', ['email'])",
        )
        .await,
        "uni.schema.createConstraint over duplicates",
    );
    assert!(constraint_names(&db).await.is_empty());

    // Edge types are targets too, and the constraint is enforced.
    run(
        &s,
        "CALL uni.schema.createConstraint('KNOWS', 'EXISTS', ['since'])",
    )
    .await?;
    assert_eq!(constraint_names(&db).await, vec!["KNOWS_since_exists"]);
    assert_constraint(
        run(
            &s,
            &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{note: 'x'}}]->(b)"),
        )
        .await,
        "edge constraint declared through the procedure",
    );
    Ok(())
}

#[tokio::test]
async fn procedure_create_label_refuses_schemaless_duplicates() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    run(&s, "CREATE (:Acct {email: 'x'}), (:Acct {email: 'x'})").await?;
    let r = run(
        &s,
        "CALL uni.schema.createLabel('Acct', {properties: {email: {type: 'STRING'}}, \
         constraints: [{type: 'UNIQUE', properties: ['email']}]})",
    )
    .await;
    assert_constraint(r, "uni.schema.createLabel with a violated UNIQUE");
    assert!(!db.schema().current().labels.contains_key("Acct"));
    Ok(())
}

#[tokio::test]
async fn create_label_unique_refuses_schemaless_duplicates() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    run(&s, "CREATE (:Acct {email: 'x'}), (:Acct {email: 'x'})").await?;
    db.flush().await?;
    assert_constraint(
        run(&s, "CREATE LABEL Acct (email STRING UNIQUE)").await,
        "CREATE LABEL ... UNIQUE over duplicates",
    );
    assert!(!db.schema().current().labels.contains_key("Acct"));
    Ok(())
}

#[tokio::test]
async fn load_schema_refuses_a_constraint_its_rows_break() -> Result<()> {
    let (db, s) = setup().await?;
    run(
        &s,
        "MATCH (p:Person) WHERE p.name IN ['a', 'b'] SET p.email = 'same'",
    )
    .await?;
    let mut schema = (*db.schema().current()).clone();
    schema
        .constraints
        .push(uni_common::core::schema::Constraint {
            name: "person_email".to_string(),
            constraint_type: uni_common::core::schema::ConstraintType::Unique {
                properties: vec!["email".to_string()],
            },
            target: uni_common::core::schema::ConstraintTarget::Label("Person".to_string()),
            enabled: true,
        });
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("schema.json");
    std::fs::write(&path, serde_json::to_string(&schema)?)?;
    assert_constraint(db.load_schema(&path).await, "load_schema");
    assert!(constraint_names(&db).await.is_empty());
    Ok(())
}

/// A transaction open while a constraint is declared is held to it at
/// commit: its rows were written before the declaration checked anything.
#[tokio::test]
async fn transaction_open_across_a_declaration_is_held_to_it() -> Result<()> {
    let (db, s) = setup().await?;
    let (edge_session, vertex_session) = (db.session(), db.session());
    let edge_tx = edge_session.tx().await?;
    edge_tx
        .execute(&format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{note: 'x'}}]->(b)"))
        .await?;
    let vertex_tx = vertex_session.tx().await?;
    vertex_tx
        .execute("CREATE (:Person {name: 'z', email: 'a@x'})")
        .await?;
    run(&s, "CREATE (:Person {name: 'y', email: 'a@x'})").await?;
    run(
        &s,
        "CREATE CONSTRAINT knows_since ON ()-[r:KNOWS]-() ASSERT EXISTS(r.since)",
    )
    .await?;
    run(
        &s,
        "CREATE CONSTRAINT email ON (p:Person) ASSERT p.email IS UNIQUE",
    )
    .await?;
    assert_constraint(edge_tx.commit().await, "commit after an EXISTS declaration");
    assert_constraint(
        vertex_tx.commit().await,
        "commit after a UNIQUE declaration",
    );
    assert_eq!(knows_count(&s).await?, 0);
    assert_eq!(
        count(&s, "MATCH (p:Person {email: 'a@x'}) RETURN count(p) AS c").await?,
        1
    );
    Ok(())
}

/// Rows committed but unflushed before a UNIQUE declaration are probed by
/// later writes: the declaration flushes them to where the probe reads.
#[tokio::test]
async fn unique_declared_over_unflushed_rows_is_enforced_against_them() -> Result<()> {
    let (_db, s) = setup().await?;
    run(&s, "MATCH (p:Person {name: 'a'}) SET p.email = 'k'").await?;
    run(
        &s,
        &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{since: 1, note: 'k'}}]->(b)"),
    )
    .await?;
    run(
        &s,
        "CREATE CONSTRAINT email ON (p:Person) ASSERT p.email IS UNIQUE",
    )
    .await?;
    run(
        &s,
        "CREATE CONSTRAINT note ON ()-[r:KNOWS]-() ASSERT r.note IS UNIQUE",
    )
    .await?;
    assert_constraint(
        run(&s, "CREATE (:Person {name: 'q', email: 'k'})").await,
        "vertex duplicate of a row unflushed at declaration",
    );
    assert_constraint(
        run(
            &s,
            "MATCH (b:Person {name: 'b'}), (c:Person {name: 'c'}) \
             CREATE (b)-[:KNOWS {since: 2, note: 'k'}]->(c)",
        )
        .await,
        "edge duplicate of a row unflushed at declaration",
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// UNIQUE property definitions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn unique_in_create_edge_type_is_enforced() -> Result<()> {
    let (db, s) = setup().await?;
    run(
        &s,
        "CREATE EDGE TYPE OWES (ref STRING UNIQUE) FROM Person TO Person",
    )
    .await?;
    assert!(
        constraint_names(&db)
            .await
            .contains(&"OWES_ref_unique".to_string())
    );
    run(
        &s,
        &format!("{ADD_EDGE}CREATE (a)-[:OWES {{ref: 'r1'}}]->(b)"),
    )
    .await?;
    assert_constraint(
        run(
            &s,
            &format!("{ADD_EDGE}CREATE (b)-[:OWES {{ref: 'r1'}}]->(a)"),
        )
        .await,
        "duplicate under CREATE EDGE TYPE ... UNIQUE",
    );
    Ok(())
}

#[tokio::test]
async fn unique_in_alter_add_property_is_enforced_and_checked() -> Result<()> {
    let (db, s) = setup().await?;
    run(&s, "ALTER LABEL Person ADD PROPERTY code STRING UNIQUE").await?;
    run(&s, "ALTER EDGE TYPE KNOWS ADD PROPERTY tag STRING UNIQUE").await?;
    let names = constraint_names(&db).await;
    assert!(
        names.contains(&"Person_code_unique".to_string()),
        "{names:?}"
    );
    assert!(names.contains(&"KNOWS_tag_unique".to_string()), "{names:?}");
    run(&s, "MATCH (p:Person {name: 'a'}) SET p.code = 'c1'").await?;
    assert_constraint(
        run(&s, "MATCH (p:Person {name: 'b'}) SET p.code = 'c1'").await,
        "duplicate under ALTER LABEL ... UNIQUE",
    );
    run(
        &s,
        &format!("{ADD_EDGE}CREATE (a)-[:KNOWS {{tag: 't'}}]->(b)"),
    )
    .await?;
    assert_constraint(
        run(
            &s,
            &format!("{ADD_EDGE}CREATE (b)-[:KNOWS {{tag: 't'}}]->(a)"),
        )
        .await,
        "duplicate under ALTER EDGE TYPE ... UNIQUE",
    );

    // Values written schemaless before the property is declared are checked.
    run(
        &s,
        "MATCH (p:Person) WHERE p.name IN ['a', 'b'] SET p.badge = 'same'",
    )
    .await?;
    assert_constraint(
        run(&s, "ALTER LABEL Person ADD PROPERTY badge STRING UNIQUE").await,
        "ALTER ... ADD PROPERTY ... UNIQUE over duplicates",
    );
    assert!(
        !db.schema().current().properties["Person"].contains_key("badge"),
        "a refused ALTER declared the property"
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// IF NOT EXISTS / IF EXISTS and derived names
// ---------------------------------------------------------------------------

#[tokio::test]
async fn if_not_exists_and_if_exists_are_honoured() -> Result<()> {
    let (db, s) = setup().await?;
    let ddl = "CREATE CONSTRAINT IF NOT EXISTS email ON (p:Person) ASSERT p.email IS UNIQUE";
    run(&s, ddl).await?;
    run(&s, ddl).await?;
    assert!(
        run(
            &s,
            "CREATE CONSTRAINT email ON (p:Person) ASSERT p.email IS UNIQUE"
        )
        .await
        .is_err(),
        "a second declaration without IF NOT EXISTS must fail"
    );
    // Same rule under another name: a no-op with IF NOT EXISTS.
    run(
        &s,
        "CREATE CONSTRAINT IF NOT EXISTS other ON (p:Person) ASSERT p.email IS UNIQUE",
    )
    .await?;
    assert_eq!(constraint_names(&db).await, vec!["email"]);

    run(&s, "DROP CONSTRAINT IF EXISTS nope").await?;
    assert!(run(&s, "DROP CONSTRAINT nope").await.is_err());
    run(&s, "DROP CONSTRAINT IF EXISTS email").await?;
    assert!(constraint_names(&db).await.is_empty());
    Ok(())
}

#[tokio::test]
async fn unnamed_constraints_get_distinct_derived_names() -> Result<()> {
    let (db, s) = setup().await?;
    run(
        &s,
        "CREATE CONSTRAINT ON (p:Person) ASSERT p.email IS UNIQUE",
    )
    .await?;
    run(&s, "CREATE CONSTRAINT ON (p:Person) ASSERT EXISTS(p.name)").await?;
    run(&s, "CREATE CONSTRAINT ON (p:Person) ASSERT p.age >= 0").await?;
    run(&s, "CREATE CONSTRAINT ON (p:Person) ASSERT p.age < 200").await?;
    run(
        &s,
        "CREATE CONSTRAINT ON ()-[r:KNOWS]-() ASSERT r.note IS UNIQUE",
    )
    .await?;
    let names = constraint_names(&db).await;
    assert_eq!(names.len(), 5, "{names:?}");
    for expected in [
        "Person_email_unique",
        "Person_name_exists",
        "Person_age_check",
        "KNOWS_note_unique",
    ] {
        assert!(
            names.contains(&expected.to_string()),
            "{expected} in {names:?}"
        );
    }
    assert!(
        names
            .iter()
            .any(|n| n.starts_with("Person_age_check_") && n.len() > "Person_age_check_".len()),
        "the second CHECK on age gets a disambiguated name: {names:?}"
    );
    // Every one of them is enforced.
    assert_constraint(
        run(&s, "CREATE (:Person {name: 'x', age: 250})").await,
        "second unnamed CHECK",
    );
    // The same unnamed rule again is an error without IF NOT EXISTS.
    assert!(
        run(
            &s,
            "CREATE CONSTRAINT ON (p:Person) ASSERT p.email IS UNIQUE"
        )
        .await
        .is_err()
    );
    Ok(())
}

/// A `UNIQUE` property definition whose derived name a different rule
/// already holds gets a distinct name rather than failing or colliding.
#[tokio::test]
async fn unique_property_with_a_taken_derived_name_gets_a_distinct_name() -> Result<()> {
    let (db, s) = setup().await?;
    run(
        &s,
        "CREATE CONSTRAINT Item_sku_unique ON (p:Person) ASSERT p.email IS UNIQUE",
    )
    .await?;
    run(&s, "CREATE LABEL Item (sku STRING UNIQUE)").await?;
    let names = constraint_names(&db).await;
    assert_eq!(names.len(), 2, "{names:?}");
    assert!(
        names.iter().any(|n| n.starts_with("Item_sku_unique_")),
        "{names:?}"
    );
    run(&s, "CREATE (:Item {sku: 's'})").await?;
    assert_constraint(
        run(&s, "CREATE (:Item {sku: 's'})").await,
        "UNIQUE under a disambiguated name",
    );
    Ok(())
}

#[tokio::test]
async fn declarations_the_write_path_cannot_enforce_are_refused() -> Result<()> {
    let (db, s) = setup().await?;
    for ddl in [
        // Undeclared label / edge type: never enforced on schemaless data.
        "CREATE CONSTRAINT c ON (n:Ghost) ASSERT n.x IS UNIQUE",
        "CREATE CONSTRAINT c ON ()-[r:GHOST]-() ASSERT EXISTS(r.x)",
        // A CHECK outside the grammar the write path evaluates.
        "CREATE CONSTRAINT c ON (p:Person) ASSERT p.age > 0 AND p.age < 10",
        "CREATE CONSTRAINT c ON (p:Person) ASSERT size(p.name) > 0",
        "CREATE CONSTRAINT c ON (p:Person) ASSERT p.age > p.email",
    ] {
        let r = run(&s, ddl).await;
        assert!(r.is_err(), "{ddl} was accepted");
        assert!(constraint_names(&db).await.is_empty(), "{ddl}");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Schema builder `unique`
// ---------------------------------------------------------------------------

#[tokio::test]
async fn schema_builder_unique_is_enforced_and_idempotent() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let apply = || async {
        db.schema()
            .label("User")
            .unique(&["email"])
            .property_nullable("email", DataType::String)
            .edge_type("FOLLOWS", &["User"], &["User"])
            .property_nullable("ref", DataType::String)
            .unique(&["ref"])
            .apply()
            .await
    };
    apply().await?;
    apply().await?;
    assert_eq!(
        constraint_names(&db).await,
        vec!["FOLLOWS_ref_unique", "User_email_unique"]
    );
    let s = db.session();
    run(
        &s,
        "CREATE (:User {email: 'e'})-[:FOLLOWS {ref: 'r'}]->(:User {email: 'f'})",
    )
    .await?;
    assert_constraint(
        run(&s, "CREATE (:User {email: 'e'})").await,
        "builder UNIQUE on a label",
    );
    assert_constraint(
        run(
            &s,
            "MATCH (a:User {email: 'f'}), (b:User {email: 'e'}) CREATE (a)-[:FOLLOWS {ref: 'r'}]->(b)",
        )
        .await,
        "builder UNIQUE on an edge type",
    );
    Ok(())
}

/// A builder batch whose UNIQUE its data already breaks records nothing, not
/// even the batch's other changes.
#[tokio::test]
async fn schema_builder_unique_over_duplicates_records_nothing() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    run(&s, "CREATE (:User {email: 'e'}), (:User {email: 'e'})").await?;
    let r = db
        .schema()
        .label("User")
        .property_nullable("email", DataType::String)
        .unique(&["email"])
        .label("Other")
        .apply()
        .await;
    assert_constraint(r, "builder unique over duplicates");
    let schema = db.schema().current();
    assert!(!schema.labels.contains_key("User"));
    assert!(!schema.labels.contains_key("Other"));
    assert!(schema.constraints.is_empty());
    Ok(())
}
