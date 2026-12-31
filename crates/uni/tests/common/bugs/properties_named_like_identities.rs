// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A property is never taken for the identity of an element.
//!
//! A plan keeps the id of `n` in the column `n._vid` and the property `p` in
//! `n.p`. So the property `` `a._vid` `` is the column `n.a._vid`, which
//! operators that looked at the end of the name read as the id of an `n.a`: an
//! `OPTIONAL MATCH` lost its match where the property was missing, and a list
//! in it came back from a subquery as a comparison.
//!
//! Such a name cannot be declared, since a declared one has no dot. Every route
//! that writes an undeclared property stores it, and it reads back the same.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(properties_named_like)'

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::{Context, Result};
use uni_db::{DataType, Session, Uni, UniError, Value};

/// What a column of the engine can end with.
const HELD: [&str; 14] = [
    "_vid",
    "_eid",
    "_src",
    "_dst",
    "_labels",
    "_type",
    "_all_props",
    "_path",
    "_length",
    "_fwd",
    "_score",
    "overflow_json",
    "__key_x",
    "__jfts_x",
];

async fn run(db: &Uni, statement: &str) -> Result<()> {
    let tx = db.session().tx().await?;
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

/// A database that declares `N` and `R`.
async fn declared() -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    run(&db, "CREATE LABEL N (id INT)").await?;
    run(&db, "CREATE EDGE TYPE R (w INT) FROM N TO N").await?;
    Ok(db)
}

/// Checks every read of a graph of three nodes in which only the first node
/// and the first of two relationships have the property `p`.
async fn check_reads(session: &Session, p: &str, at: &str, wrong: &mut Vec<String>) -> Result<()> {
    let reads: [(String, &[&str]); 14] = [
        (
            format!("MATCH (n:N) RETURN n.id, n.{p}"),
            &["[Int(1), Int(7)]", "[Int(2), Null]", "[Int(3), Null]"],
        ),
        (
            format!("MATCH (n:N) WHERE n.{p} = 7 RETURN n.id"),
            &["[Int(1)]"],
        ),
        (format!("MATCH (n:N) WHERE n.{p} = 0 RETURN n.id"), &[]),
        (
            format!("MATCH (n:N) RETURN properties(n).{p}"),
            &["[Int(7)]", "[Null]", "[Null]"],
        ),
        // `m` is a match whether or not it has the property.
        (
            format!(
                "MATCH (n:N) OPTIONAL MATCH (n)-[:R]->(m:N) WHERE m.{p} IS NULL \
                 RETURN n.id, m.id"
            ),
            &["[Int(1), Int(2)]", "[Int(2), Int(3)]", "[Int(3), Null]"],
        ),
        (
            format!(
                "MATCH (n:N) OPTIONAL MATCH (n)-[r:R]->(m:N) WHERE coalesce(r.{p}, 0) >= 0 \
                 RETURN n.id, m.id"
            ),
            &["[Int(1), Int(2)]", "[Int(2), Int(3)]", "[Int(3), Null]"],
        ),
        (
            format!("MATCH (n:N) RETURN n.id, EXISTS {{ MATCH (n)-[:R]->(m) WHERE n.{p} = 7 }}"),
            &[
                "[Int(1), Bool(true)]",
                "[Int(2), Bool(false)]",
                "[Int(3), Bool(false)]",
            ],
        ),
        (
            format!(
                "MATCH (n:N) RETURN n.id, n.{p}, COUNT {{ MATCH (n)-[:R]->(m) }}, \
                 size([(n)-[:R]->(m) | m.{p}])"
            ),
            &[
                "[Int(1), Int(7), Int(1), Int(1)]",
                "[Int(2), Null, Int(1), Int(1)]",
                "[Int(3), Null, Int(0), Int(0)]",
            ],
        ),
        (
            format!("MATCH (n:N) CALL {{ WITH n RETURN n.{p} AS x }} RETURN n.id, x"),
            &["[Int(1), Int(7)]", "[Int(2), Null]", "[Int(3), Null]"],
        ),
        (
            format!("MATCH (:N)-[r:R]-(:N) WITH DISTINCT r RETURN r.w, r.{p}"),
            &["[Int(1), Int(8)]", "[Int(2), Null]"],
        ),
        (
            format!("MATCH (:N)-[r:R]-(:N) RETURN DISTINCT r.w, r.{p}"),
            &["[Int(1), Int(8)]", "[Int(2), Null]"],
        ),
        (
            format!("MATCH (n:N) RETURN DISTINCT n.{p}"),
            &["[Int(7)]", "[Null]"],
        ),
        (
            format!("MATCH (n:N) WITH collect(n) AS ns UNWIND ns AS n RETURN n.id, n.{p}"),
            &["[Int(1), Int(7)]", "[Int(2), Null]", "[Int(3), Null]"],
        ),
        (
            format!("MATCH (n:N) RETURN n.{p} ORDER BY n.{p} DESC, n.id LIMIT 3"),
            &["[Int(7)]", "[Null]", "[Null]"],
        ),
    ];
    for (statement, expected) in reads {
        match rows(session, &statement).await {
            Ok(got) if got == expected => {}
            got => wrong.push(format!("{at}: {statement}: {got:?}")),
        }
    }
    Ok(())
}

/// What is stored under such a name reads the same from memory, from storage,
/// in a fork, after a reopen and once the row was written again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn properties_named_like_identities_read_as_properties() -> Result<()> {
    let mut wrong = Vec::new();
    for held in HELD {
        let p = format!("`a.{held}`");
        let dir = tempfile::tempdir()?;
        let uri = dir.path().join("db").display().to_string();
        let db = Uni::open(&uri).build().await?;
        run(&db, "CREATE LABEL N (id INT)").await?;
        run(&db, "CREATE EDGE TYPE R (w INT) FROM N TO N").await?;
        run(
            &db,
            &format!(
                "CREATE (x:N {{id: 1, a: 'own', {p}: 7}}), (y:N {{id: 2, a: 'own'}}), \
                 (z:N {{id: 3}}), (x)-[:R {{w: 1, {p}: 8}}]->(y), (y)-[:R {{w: 2}}]->(z)"
            ),
        )
        .await?;
        check_reads(&db.session(), &p, "unflushed", &mut wrong).await?;
        db.flush().await?;
        check_reads(&db.session(), &p, "flushed", &mut wrong).await?;
        let fork = db.session().fork("f").await?;
        check_reads(&fork, &p, "fork", &mut wrong).await?;
        drop(fork);
        db.shutdown().await?;
        let db = Uni::open(&uri).build().await?;
        check_reads(&db.session(), &p, "reopened", &mut wrong).await?;

        // A write that carries the row on keeps the property, and `n.a`.
        let tx = db.session().tx().await?;
        let result = tx
            .query(&format!(
                "MATCH (n:N {{id: 1}}) SET n.z = 1 RETURN n.a, n.{p}, n.z"
            ))
            .await?;
        let got = format!("{:?}", result.rows()[0].values());
        if got != "[String(\"own\"), Int(7), Int(1)]" {
            wrong.push(format!("{p} after SET: {got}"));
        }
        tx.commit().await?;
        check_reads(&db.session(), &p, "rewritten", &mut wrong).await?;
        db.shutdown().await?;
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A list was made the alternatives of a comparison: a parameter called
/// `{..}._vid` once held the ids of a batch.
#[tokio::test]
async fn properties_named_like_identities_may_hold_a_list() -> Result<()> {
    let db = Uni::temporary().build().await?;
    run(&db, "CREATE (:S {id: 1, `a._vid`: [1, 2]})").await?;
    for statement in [
        "MATCH (n:S) CALL { WITH n RETURN n.`a._vid` AS x } RETURN x",
        "MATCH (n:S) CALL { WITH n MATCH (m:S) WHERE n.`a._vid` = [1, 2] RETURN m.id AS i } \
         RETURN [i, 2] AS x",
        "MATCH (n:S) RETURN COLLECT { MATCH (m:S) RETURN n.`a._vid` }[0] AS x",
    ] {
        let got = rows(&db.session(), statement).await?;
        assert_eq!(got, ["[List([Int(1), Int(2)])]"], "{statement}");
    }
    Ok(())
}

/// Every route that takes the names of properties stores such a one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn properties_named_like_identities_are_written_by_every_route() -> Result<()> {
    let mut wrong = Vec::new();
    for held in ["_vid", "_type", "overflow_json", "__key_x"] {
        let name = format!("a.{held}");
        let p = format!("`{name}`");
        let entry = Value::Map(HashMap::from([(name.clone(), Value::Int(7))]));
        let row = HashMap::from([
            ("id".to_owned(), Value::Int(1)),
            (name.clone(), Value::Int(7)),
        ]);

        let db = Uni::temporary().build().await?;
        for declare in [true, false] {
            for (i, statement) in [
                format!("CREATE (n:$label {{id: 1, {p}: 7}})"),
                format!("CREATE (n:$label {{id: 1}}) SET n.{p} = 7"),
                format!("CREATE (n:$label {{id: 1}}) SET n += {{{p}: 7}}"),
                format!("CREATE (n:$label) SET n = {{id: 1, {p}: 7}}"),
                "CREATE (n:$label {id: 1}) SET n += $entry".to_owned(),
                format!("MERGE (n:$label {{id: 1, {p}: 7}})"),
                format!("MERGE (n:$label {{id: 1}}) ON CREATE SET n.{p} = 7"),
                "UNWIND [$entry] AS row CREATE (n:$label {id: 1}) SET n += row".to_owned(),
                format!("CREATE (n:$label {{id: 1}}) FOREACH (x IN [7] | SET n.{p} = x)"),
            ]
            .into_iter()
            .enumerate()
            {
                let label = format!("L{i}{declare}");
                if declare {
                    run(&db, &format!("CREATE LABEL {label} (id INT)")).await?;
                }
                let statement = statement.replace("$label", &label);
                let tx = db.session().tx().await?;
                tx.execute_with(&statement)
                    .param("entry", entry.clone())
                    .run()
                    .await
                    .with_context(|| statement.clone())?;
                tx.commit().await?;
                check_written(&db, &label, &p, "Int(7)", &statement, &mut wrong).await?;
            }
        }

        let db = declared().await?;
        let tx = db.session().tx().await?;
        let ids = tx.bulk_insert_vertices("N", vec![row.clone()]).await?;
        let edge = HashMap::from([(name.clone(), Value::Int(7))]);
        tx.bulk_insert_edges("R", vec![(ids[0], ids[0], edge)])
            .await?;
        tx.commit().await?;
        check_written(&db, "N", &p, "Int(7)", "bulk insert", &mut wrong).await?;
        let got = rows(&db.session(), &format!("MATCH ()-[r:R]->() RETURN r.{p}")).await?;
        if got != ["[Int(7)]"] {
            wrong.push(format!("{p}: bulk insert of an edge: {got:?}"));
        }

        let files = tempfile::tempdir()?;
        for format in ["csv", "parquet"] {
            let file = files.path().join(format!("n.{format}"));
            run(
                &db,
                &format!("COPY N TO '{}'", crate::paths::slashed(&file)),
            )
            .await?;
            let fresh = declared().await?;
            run(
                &fresh,
                &format!("COPY N FROM '{}'", crate::paths::slashed(&file)),
            )
            .await?;
            // Text has no types, and nothing declares this one.
            let value = if format == "csv" {
                "String(\"7\")"
            } else {
                "Int(7)"
            };
            check_written(&fresh, "N", &p, value, format, &mut wrong).await?;
        }

        let db = declared().await?;
        let tx = db.session().tx().await?;
        let mut bulk = tx.bulk_writer().build()?;
        bulk.insert_vertices("N", vec![row.clone()]).await?;
        bulk.commit().await?;
        tx.commit().await?;
        check_written(&db, "N", &p, "Int(7)", "bulk writer", &mut wrong).await?;

        let db = declared().await?;
        let tx = db.session().tx().await?;
        let mut appender = tx.appender("N").build()?;
        appender.append(row.clone()).await?;
        appender.finish().await?;
        tx.commit().await?;
        check_written(&db, "N", &p, "Int(7)", "appender", &mut wrong).await?;

        // The one route that names a storage column.
        for declaration in [
            format!("CREATE LABEL D (id INT, {p} INT)"),
            format!("ALTER LABEL N ADD PROPERTY {p} INT"),
        ] {
            match run(&db, &declaration).await {
                Err(error) if format!("{error:#}").contains("cannot contain '.'") => {}
                other => wrong.push(format!("{declaration}: {other:?}")),
            }
        }
        match db
            .schema()
            .label("E")
            .property_nullable(&name, DataType::Int64)
            .apply()
            .await
        {
            Err(error) if error.to_string().contains("cannot contain '.'") => {}
            other => wrong.push(format!("{p}: declared by the builder: {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Checks the only `label` node before and after a flush.
async fn check_written(
    db: &Uni,
    label: &str,
    p: &str,
    value: &str,
    route: &str,
    wrong: &mut Vec<String>,
) -> Result<()> {
    for at in ["unflushed", "flushed"] {
        let read =
            format!("MATCH (n:{label}) RETURN n.id, n.{p}, properties(n).{p}, size(keys(n))");
        let got = rows(&db.session(), &read).await?;
        if got != [format!("[Int(1), {value}, {value}, Int(2)]")] {
            wrong.push(format!("{route}, {at}: {read}: {got:?}"));
        }
        db.flush().await?;
    }
    Ok(())
}

/// A column of a reserved name was left out of an import without a word.
#[tokio::test]
async fn a_file_with_a_reserved_column_is_refused() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for (target, header) in [
        ("N", "id,_score"),
        ("N", "id,_eid"),
        ("N", "id,__key_x"),
        ("R", "_src,_dst,_label"),
    ] {
        let db = declared().await?;
        let file = dir.path().join("in.csv");
        let name = header.rsplit(',').next().unwrap_or_default();
        // As many cells as columns.
        std::fs::write(
            &file,
            format!(
                "{header}\n{}\n",
                vec!["0"; header.split(',').count()].join(",")
            ),
        )?;
        let tx = db.session().tx().await?;
        let result = tx
            .execute(&format!(
                "COPY {target} FROM '{}'",
                crate::paths::slashed(&file)
            ))
            .await;
        assert!(
            matches!(&result, Err(UniError::InvalidIdentifier { name: refused, .. }) if refused == name),
            "{header}: {:?}",
            result.map(|_| ())
        );
        tx.rollback();
    }
    // The columns an export writes for its own use are no properties.
    let db = declared().await?;
    let file = dir.path().join("own.csv");
    std::fs::write(&file, "_vid,id\n41,1\n")?;
    run(
        &db,
        &format!("COPY N FROM '{}'", crate::paths::slashed(&file)),
    )
    .await?;
    assert_eq!(
        rows(&db.session(), "MATCH (n:N) RETURN n.id, size(keys(n))").await?,
        ["[Int(1), Int(1)]"]
    );
    Ok(())
}

/// The key columns of an index are computed when a row is stored. A value given
/// for one was accepted once some label had the index, and never read.
#[tokio::test]
async fn a_key_column_of_an_index_cannot_be_written() -> Result<()> {
    let db = Uni::temporary().build().await?;
    run(&db, "CREATE LABEL Event (id INT, ts DATETIME)").await?;
    run(&db, "CREATE INDEX idx_ts FOR (e:Event) ON (e.ts)").await?;
    let key = "__key_dt_ts";
    for statement in [
        format!("CREATE (:Event {{id: 1, `{key}`: 5}})"),
        format!("CREATE (:Other {{id: 1, `{key}`: 5}})"),
        "CREATE (e:Event {id: 1}) SET e += $entry".to_owned(),
    ] {
        let tx = db.session().tx().await?;
        let result = tx
            .execute_with(&statement)
            .param(
                "entry",
                Value::Map(HashMap::from([(key.to_owned(), Value::Int(5))])),
            )
            .run()
            .await;
        assert!(
            matches!(&result, Err(UniError::InvalidIdentifier { name, .. }) if name == key),
            "{statement}: {:?}",
            result.map(|_| ())
        );
        tx.rollback();
    }
    // A write that carries on a row of the index is none of these.
    run(
        &db,
        "CREATE (:Event {id: 1, ts: datetime('2026-01-01T12:00:00Z')})",
    )
    .await?;
    db.flush().await?;
    run(&db, "MATCH (e:Event) SET e.id = 2").await?;
    db.flush().await?;
    let read = "MATCH (e:Event) WHERE e.ts = datetime('2026-01-01T12:00:00Z') RETURN e.id";
    assert_eq!(rows(&db.session(), read).await?, ["[Int(2)]"]);
    Ok(())
}
