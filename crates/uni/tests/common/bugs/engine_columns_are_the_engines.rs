// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The columns the engine derives are filled by the engine alone.
//!
//! An expression index keeps `lower(n.email)` in a column `_gen_..`, and a
//! MUVERA index the encoding of a multi-vector in `__fde_..`. Both columns are
//! declared, and a declared name passed the check of reserved names, so a value
//! a caller gave for one stood in for the one the engine computes. The value
//! also went stale: `REMOVE` of the property it was computed from kept it, and
//! a bulk load, a `COPY` and a label gained later never computed it.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(engine_columns)'

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::{Context, Result};
use uni_db::api::fork_diff::PromotePattern;
use uni_db::core::schema::SchemaManager;
use uni_db::{DataType, Session, Uni, UniError, Value};

type Row = HashMap<String, Value>;

const FDE: &str = "__fde_tok_idx";

/// The column of `lower(email)`.
fn generated() -> String {
    SchemaManager::generated_column_name("lower(email)")
}

fn text(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn user(id: i64, email: &str) -> Row {
    HashMap::from([
        ("id".to_owned(), Value::Int(id)),
        ("email".to_owned(), text(email)),
    ])
}

async fn run(session: &Session, statement: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(statement)
        .await
        .with_context(|| statement.to_owned())?;
    tx.commit().await?;
    Ok(())
}

/// The rows of `statement`, each as text, sorted.
async fn rows(session: &Session, statement: &str) -> Result<Vec<String>> {
    let result = session
        .query(statement)
        .await
        .with_context(|| statement.to_owned())?;
    let mut rows: Vec<String> = result
        .rows()
        .iter()
        .map(|row| format!("{:?}", row.values()))
        .collect();
    rows.sort();
    Ok(rows)
}

/// Declares `User`, whose `email` has an expression index, and `Doc`, whose
/// `tokens` have a MUVERA index.
async fn declare(db: &Uni) -> Result<()> {
    db.schema()
        .label("User")
        .property_nullable("id", DataType::Int64)
        .property_nullable("email", DataType::String)
        .done()
        .label("Doc")
        .property_nullable("id", DataType::Int64)
        .property_nullable(
            "tokens",
            DataType::List(Box::new(DataType::Vector { dimensions: 2 })),
        )
        .done()
        // `tokens` without an index. An undeclared property holds no list of lists.
        .label("Plain")
        .property_nullable("id", DataType::Int64)
        .property_nullable(
            "tokens",
            DataType::List(Box::new(DataType::Vector { dimensions: 2 })),
        )
        .done()
        .edge_type("KNOWS", &["User"], &["User"])
        .property_nullable("w", DataType::Int64)
        .apply()
        .await?;
    let session = db.session();
    run(
        &session,
        "CREATE INDEX lower_email FOR (u:User) ON (lower(u.email))",
    )
    .await?;
    run(
        &session,
        "CREATE VECTOR INDEX tok_idx FOR (d:Doc) ON (d.tokens) \
         OPTIONS {type: 'muvera', k_sim: 2, reps: 2, d_proj: 2, inner: 'flat'}",
    )
    .await
}

async fn declared() -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    declare(&db).await?;
    Ok(db)
}

/// Notes `route` unless it was refused for the property name `name`.
fn expect_refused<T>(route: &str, name: &str, result: Result<T>, wrong: &mut Vec<String>) {
    let is_it =
        |e: &UniError| matches!(e, UniError::InvalidIdentifier { name: n, .. } if n == name);
    match result {
        Ok(_) => wrong.push(format!("{route}: {name} was accepted")),
        Err(error) => {
            let typed = error.downcast_ref::<UniError>().is_some_and(is_it)
                || error
                    .chain()
                    .any(|cause| cause.downcast_ref::<UniError>().is_some_and(is_it));
            if !typed {
                wrong.push(format!("{route}: {name}: {error:#}"));
            }
        }
    }
}

/// Notes the users whose generated column is not the lower case of `email`.
async fn check_users(session: &Session, at: &str, wrong: &mut Vec<String>) -> Result<()> {
    let read = format!(
        "MATCH (u:User) RETURN u.id, u.email, u.{} AS held, lower(u.email) AS want",
        generated()
    );
    let result = session.query(&read).await?;
    if result.rows().is_empty() {
        wrong.push(format!("{at}: no users"));
    }
    for row in result.rows() {
        if row.value("held") != row.value("want") {
            wrong.push(format!("{at}: {:?}", row.values()));
        }
    }
    Ok(())
}

/// No route takes a value for such a column, on the label that declares it, on
/// another one, or on a relationship.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_columns_are_refused_on_every_write_route() -> Result<()> {
    let mut wrong = Vec::new();
    let db = declared().await?;
    let session = db.session();
    run(&session, "CREATE (:User {id: 0, email: 'Zero'})").await?;
    run(&session, "CREATE (:Doc {id: 0}), (:Plain {id: 0})").await?;
    run(
        &session,
        "MATCH (u:User {id: 0}) CREATE (u)-[:KNOWS {w: 0}]->(u)",
    )
    .await?;

    for name in [
        generated(),
        FDE.to_owned(),
        // No index has this one.
        "_gen_other".to_owned(),
    ] {
        let entry = Value::Map(HashMap::from([(name.clone(), text("forged"))]));
        for label in ["User", "Doc", "Plain", "Undeclared"] {
            for statement in [
                format!("CREATE (n:{label} {{id: 1, `{name}`: 'forged'}})"),
                format!("CREATE (n:{label} $entry)"),
                format!("CREATE (n:{label} {{id: 1}}) SET n.`{name}` = 'forged'"),
                format!("CREATE (n:{label} {{id: 1}}) SET n += $entry"),
                format!("CREATE (n:{label} {{id: 1}}) SET n = $entry"),
                format!("MERGE (n:{label} {{id: 2}}) ON CREATE SET n += $entry"),
                format!("MERGE (n:{label} {{id: 2, `{name}`: 'forged'}})"),
                format!("UNWIND [$entry] AS row CREATE (n:{label}) SET n = row"),
                format!("CREATE (n:{label} {{id: 1}}) FOREACH (x IN [$entry] | SET n += x)"),
            ] {
                let tx = session.tx().await?;
                let result = tx
                    .execute_with(&statement)
                    .param("entry", entry.clone())
                    .run()
                    .await;
                expect_refused(&statement, &name, result.map_err(Into::into), &mut wrong);
                tx.rollback();
            }
        }
        for statement in [
            "MATCH (n:User {id: 0}) SET n += $entry",
            "MATCH (n:User {id: 0}) SET n = $entry",
            "MERGE (n:User {id: 0}) ON MATCH SET n += $entry",
            "MATCH (:User)-[r:KNOWS]->() SET r += $entry",
            "MATCH (:User)-[r:KNOWS]->() SET r = $entry",
            "MATCH (n:User {id: 0}) CREATE (n)-[r:KNOWS]->(n) SET r = $entry",
        ] {
            let tx = session.tx().await?;
            let result = tx
                .execute_with(statement)
                .param("entry", entry.clone())
                .run()
                .await;
            expect_refused(statement, &name, result.map_err(Into::into), &mut wrong);
            tx.rollback();
        }

        let tx = session.tx().await?;
        let ids = tx
            .bulk_insert_vertices("User", vec![user(1, "One")])
            .await?;
        let edge = HashMap::from([(name.clone(), text("forged"))]);
        let result = tx
            .bulk_insert_edges("KNOWS", vec![(ids[0], ids[0], edge)])
            .await;
        expect_refused(
            "bulk insert of an edge",
            &name,
            result.map_err(Into::into),
            &mut wrong,
        );
        tx.rollback();

        let files = tempfile::tempdir()?;
        let file = files.path().join("in.csv");
        std::fs::write(&file, format!("id,{name}\n1,forged\n"))?;
        let forged = HashMap::from([
            ("id".to_owned(), Value::Int(1)),
            (name.clone(), text("forged")),
        ]);
        for label in ["User", "Doc"] {
            let tx = session.tx().await?;
            let result = tx.bulk_insert_vertices(label, vec![forged.clone()]).await;
            expect_refused(
                &format!("bulk insert of {label}"),
                &name,
                result.map_err(Into::into),
                &mut wrong,
            );
            tx.rollback();

            let tx = session.tx().await?;
            let mut bulk = tx.bulk_writer().build()?;
            let result = bulk.insert_vertices(label, vec![forged.clone()]).await;
            expect_refused(
                &format!("bulk writer of {label}"),
                &name,
                result,
                &mut wrong,
            );
            bulk.abort().await?;
            tx.rollback();

            let tx = session.tx().await?;
            let mut appender = tx.appender(label).batch_size(1).build()?;
            let result = appender.append(forged.clone()).await;
            expect_refused(
                &format!("appender of {label}"),
                &name,
                result.map_err(Into::into),
                &mut wrong,
            );
            appender.abort().await?;
            tx.rollback();

            let statement = format!("COPY {label} FROM '{}'", crate::paths::slashed(&file));
            let tx = session.tx().await?;
            let result = tx.execute(&statement).await;
            expect_refused(&statement, &name, result.map_err(Into::into), &mut wrong);
            tx.rollback();
        }
    }
    assert_eq!(
        rows(&session, "MATCH (n) RETURN count(n)").await?,
        ["[Int(3)]"]
    );
    check_users(&session, "after the refusals", &mut wrong).await?;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Rows that hold such columns can be updated and copied in every form, from
/// memory, from storage, after a reopen and on a fork.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_columns_do_not_stand_in_the_way_of_an_update() -> Result<()> {
    let mut wrong = Vec::new();
    let dir = tempfile::tempdir()?;
    let uri = dir.path().join("db").display().to_string();
    let mut db = Uni::open(&uri).build().await?;
    declare(&db).await?;
    run(
        &db.session(),
        "CREATE (:User {id: 1, email: 'One'}), (:Doc {id: 1, tokens: [[1.0, 0.0], [0.0, 1.0]]})",
    )
    .await?;
    let updates = [
        "MATCH (n:User {id: 1}) SET n.note = 'a'",
        "MATCH (n:User {id: 1}) SET n += properties(n)",
        "MATCH (n:User {id: 1}) SET n = properties(n)",
        "MATCH (n:User {id: 1}) SET n = n",
        "MATCH (n:User {id: 1}) REMOVE n.note",
        "MATCH (n:User {id: 1}) SET n:Plain",
        "MATCH (n:User {id: 1}) MERGE (m:User {id: 1}) ON MATCH SET m += properties(n)",
        "MATCH (n:User {id: 1}) CREATE (m:User) SET m = properties(n)",
        "MATCH (n:User {id: 1}) WITH n LIMIT 1 CREATE (m:User) SET m = n",
        "MATCH (n:Doc) SET n.note = 'a'",
        "MATCH (n:Doc) SET n += properties(n)",
        "MATCH (n:Doc) WITH n LIMIT 1 CREATE (m:Doc) SET m = n",
    ];
    for at in ["unflushed", "flushed", "reopened"] {
        for update in updates {
            run(&db.session(), update)
                .await
                .with_context(|| at.to_owned())?;
        }
        check_users(&db.session(), at, &mut wrong).await?;
        for label in ["User", "Doc"] {
            // Nothing shows the columns as properties of the node.
            let read = format!(
                "MATCH (n:{label}) UNWIND keys(n) + keys(properties(n)) AS k RETURN DISTINCT k"
            );
            let keys = rows(&db.session(), &read).await?.join(" ");
            if keys.contains("_gen_") || keys.contains("__fde_") {
                wrong.push(format!("{at}: {label}: {keys}"));
            }
        }
        db.flush().await?;
        if at == "flushed" {
            db.shutdown().await?;
            db = Uni::open(&uri).build().await?;
        }
    }
    let fork = db.session().fork("f").await?;
    for update in updates {
        run(&fork, update).await.context("fork")?;
    }
    check_users(&fork, "fork", &mut wrong).await?;
    fork.flush().await?;
    check_users(&fork, "flushed fork", &mut wrong).await?;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// What a write statement returns has no such property either.
#[tokio::test]
async fn engine_columns_are_not_in_a_node_a_write_returns() -> Result<()> {
    let db = declared().await?;
    let tx = db.session().tx().await?;
    for statement in [
        "CREATE (n:User {id: 1, email: 'One'}) RETURN n",
        "MATCH (n:User) SET n += {id: 2} RETURN n",
        "MATCH (n:User) SET n.id = 3 RETURN n",
        "MATCH (n:User) REMOVE n.id RETURN n",
        "MERGE (n:User {email: 'One'}) RETURN n",
        "MATCH (n:User) SET n:Plain RETURN n",
        "MATCH (n:User) SET n.id = 4 WITH n RETURN n",
        "MATCH (n:User) RETURN n",
    ] {
        let result = tx.query(statement).await?;
        let Some(Value::Node(node)) = result.rows()[0].value("n") else {
            panic!("{statement}: no node");
        };
        assert!(
            !node.properties.contains_key(&generated()),
            "{statement}: {:?}",
            node.properties
        );
    }
    Ok(())
}

/// The column follows its source whatever writes the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_columns_follow_their_source_on_every_route() -> Result<()> {
    let mut wrong = Vec::new();
    let db = declared().await?;
    let session = db.session();
    let files = tempfile::tempdir()?;
    let file = files.path().join("in.csv");
    std::fs::write(&file, "id,email\n1,FromFile\n")?;
    let copy = format!("COPY User FROM '{}'", crate::paths::slashed(&file));

    for flush in [false, true] {
        for statement in [
            "CREATE (:User {id: 1, email: 'One'}), (:User {id: 2})",
            "CREATE (:Plain {id: 3, email: 'Three'})",
            "MATCH (u:User {id: 1}) SET u.email = 'Other'",
            "MATCH (u:User {id: 1}) SET u += {email: 'Third'}",
            "MATCH (u:User {id: 1}) SET u = {id: 1, email: 'Fourth'}",
            "MATCH (u:User {id: 1}) REMOVE u.email",
            "MATCH (u:User {id: 1}) SET u.email = 'Again'",
            "MATCH (u:User {id: 1}) SET u.email = null",
            "MATCH (u:User {id: 2}) SET u = {id: 2, email: 'Two'}",
            "MATCH (u:User {id: 2}) SET u = {id: 2}",
            // A label gained by a vertex that has the source already.
            "MATCH (p:Plain {id: 3}) SET p:User",
            "MATCH (u:User {id: 3}) REMOVE u:User SET u.email = 'Moved'",
            "MATCH (p:Plain {id: 3}) SET p.email = 'Both', p:User",
            copy.as_str(),
        ] {
            run(&session, statement).await?;
            if flush {
                db.flush().await?;
            }
            check_users(
                &session,
                &format!("{statement} (flush: {flush})"),
                &mut wrong,
            )
            .await?;
        }

        let tx = session.tx().await?;
        tx.bulk_insert_vertices("User", vec![user(10, "BulkInsert")])
            .await?;
        let mut bulk = tx.bulk_writer().build()?;
        bulk.insert_vertices("User", vec![user(11, "BulkWriter")])
            .await?;
        bulk.commit().await?;
        tx.commit().await?;
        let tx = session.tx().await?;
        let mut appender = tx.appender("User").build()?;
        appender.append(user(12, "Appender")).await?;
        appender.finish().await?;
        tx.commit().await?;
        if flush {
            db.flush().await?;
        }
        check_users(&session, &format!("bulk (flush: {flush})"), &mut wrong).await?;
        run(&session, "MATCH (n) DETACH DELETE n").await?;
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A log replayed at open, and a promoted fork, hold the columns too. Promoting
/// again finds the rows it promoted: the columns are no part of their content.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_columns_survive_a_replay_and_a_promote() -> Result<()> {
    let mut wrong = Vec::new();
    let dir = tempfile::tempdir()?;
    let uri = dir.path().join("db").display().to_string();
    let db = Uni::open(&uri).build().await?;
    declare(&db).await?;
    run(&db.session(), "CREATE (:User {id: 1, email: 'One'})").await?;
    db.flush().await?;
    run(&db.session(), "CREATE (:User {id: 2, email: 'Two'})").await?;
    // Left without a flush: the open replays the log.
    drop(db);
    let db = Uni::open(&uri).build().await?;
    check_users(&db.session(), "replayed", &mut wrong).await?;
    // A row that lost a property holds a null for it when it is flushed.
    run(&db.session(), "MATCH (u:User {id: 2}) SET u.note = 'x'").await?;
    run(&db.session(), "MATCH (u:User {id: 2}) REMOVE u.note").await?;
    db.flush().await?;

    let fork = db.session().fork("f").await?;
    run(&fork, "CREATE (:User {id: 3, email: 'Three'})").await?;
    drop(fork);
    for inserted in [1, 0] {
        let report = db
            .promote_from_fork("f", &[PromotePattern::label("User")])
            .await?;
        assert_eq!(report.vertices_inserted, inserted, "{report:?}");
        db.flush().await?;
        check_users(&db.session(), "promoted", &mut wrong).await?;
        assert_eq!(
            rows(&db.session(), "MATCH (u:User) RETURN u.id").await?,
            ["[Int(1)]", "[Int(2)]", "[Int(3)]"]
        );
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The encoding of a multi-vector does not outlive it, and a vertex that gains
/// the label gets one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_columns_of_a_multi_vector_follow_it() -> Result<()> {
    let db = declared().await?;
    let session = db.session();
    let held = |id: i64| format!("MATCH (d:Doc {{id: {id}}}) RETURN d.`{FDE}` IS NOT NULL");
    run(
        &session,
        "CREATE (:Doc {id: 1, tokens: [[1.0, 0.0], [0.0, 1.0]]}), (:Plain {id: 2})",
    )
    .await?;
    db.flush().await?;
    assert_eq!(rows(&session, &held(1)).await?, ["[Bool(true)]"]);

    for (statement, id, has) in [
        ("MATCH (d:Doc {id: 1}) SET d.note = 'x'", 1, true),
        ("MATCH (d:Doc {id: 1}) REMOVE d.tokens", 1, false),
        ("MATCH (d:Doc {id: 1}) SET d.tokens = [[1.0, 0.0]]", 1, true),
        ("MATCH (d:Doc {id: 1}) SET d.tokens = null", 1, false),
        (
            "MATCH (p:Plain {id: 2}) SET p.tokens = [[0.0, 1.0]]",
            2,
            false,
        ),
        ("MATCH (p:Plain {id: 2}) SET p:Doc", 2, true),
        ("MATCH (d:Doc {id: 2}) SET d = {id: 2}", 2, false),
    ] {
        run(&session, statement).await?;
        db.flush().await?;
        let want: Vec<String> = if statement.starts_with("MATCH (p:Plain {id: 2}) SET p.tokens") {
            // Not a `Doc` yet.
            Vec::new()
        } else {
            vec![format!("[Bool({has})]")]
        };
        assert_eq!(rows(&session, &held(id)).await?, want, "{statement}");
    }
    Ok(())
}

/// Rows written before the index have no value until they are written again.
#[tokio::test]
async fn engine_columns_are_filled_when_an_older_row_is_updated() -> Result<()> {
    let mut wrong = Vec::new();
    let db = Uni::temporary().build().await?;
    let session = db.session();
    run(&session, "CREATE LABEL User (id INT, email STRING)").await?;
    run(&session, "CREATE (:User {id: 1, email: 'One'})").await?;
    db.flush().await?;
    run(
        &session,
        "CREATE INDEX lower_email FOR (u:User) ON (lower(u.email))",
    )
    .await?;
    run(&session, "MATCH (u:User) SET u.id = 2").await?;
    check_users(&session, "unflushed", &mut wrong).await?;
    db.flush().await?;
    check_users(&session, "flushed", &mut wrong).await?;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
