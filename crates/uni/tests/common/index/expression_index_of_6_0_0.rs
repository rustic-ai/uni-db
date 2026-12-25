// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The expression indexes of an earlier version go on working.
//!
//! 6.0.0 named the column of `replace(s, "a(", "")` after that text with
//! `a(` in upper case, so `replace(s, "A(", "")` had the same column. The
//! catalog here is written by hand as 6.0.0 left it: one column, which holds
//! the first expression, and two indexes on it.

// Rust guideline compliant

use std::path::Path;

use anyhow::{Context as _, Result};
use serde_json::json;
use uni_db::{Session, Uni, Value};

const LOWER: &str = "replace(n.s, 'a(', '')";
const UPPER: &str = "replace(n.s, 'A(', '')";

/// A generated column as a catalog records it.
#[derive(Clone, Copy, Debug)]
struct Column {
    name: &'static str,
    expression: &'static str,
}

/// The column of 6.0.0.
const RELEASED: Column = Column {
    name: "_gen_REPLACE_s___A_c9ae56829326ff14",
    expression: r#"replace(s, "a(", "")"#,
};

/// One whose name is now that of `UPPER`, which it does not hold.
const TAKEN: Column = Column {
    name: "_gen_REPLACE_s___A_a1a3fee9170c783c",
    expression: "replace(s, 'a(', '')",
};

/// A store with an empty label `S` and `column` under two indexes.
async fn stored(path: &Path, column: Column) -> Result<()> {
    let db = open(path).await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE LABEL S (s STRING)").await?;
    tx.commit().await?;
    db.shutdown().await?;

    let file = [path.join("storage/catalog"), path.join("catalog")]
        .into_iter()
        .map(|dir| dir.join("schema.json"))
        .find(|file| file.is_file())
        .context("no catalog")?;
    let mut catalog: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&file)?)?;
    let mut generated = catalog["properties"]["S"]["s"].clone();
    generated["nullable"] = json!(true);
    generated["generation_expression"] = json!(column.expression);
    catalog["properties"]["S"][column.name] = generated;
    let index = |name: &str| {
        json!({
            "type": "Scalar",
            "name": name,
            "label": "S",
            "properties": [column.name],
            "index_type": "BTree",
            "where_clause": null
        })
    };
    catalog["indexes"] = json!([index("lower_a"), index("upper_a")]);
    std::fs::write(&file, serde_json::to_string_pretty(&catalog)?)?;
    Ok(())
}

async fn open(path: &Path) -> Result<Uni> {
    Ok(Uni::open(path.to_string_lossy()).build().await?)
}

async fn write(session: &Session, statement: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(statement).await?;
    tx.commit().await?;
    Ok(())
}

async fn strings(session: &Session, query: &str) -> Result<Vec<Value>> {
    let result = session
        .query(query)
        .await
        .with_context(|| query.to_owned())?;
    Ok(result
        .rows()
        .iter()
        .map(|row| row.values()[0].clone())
        .collect())
}

/// Checks both expressions, and the column, over the rows `of`.
async fn answers(session: &Session, column: Column, of: &[&str]) -> Result<()> {
    let values = |texts: Vec<String>| texts.into_iter().map(Value::String).collect::<Vec<_>>();
    for (expression, removed) in [(LOWER, "a("), (UPPER, "A(")] {
        let want: Vec<String> = of
            .iter()
            .filter(|s| s.replace(removed, "") == "x")
            .map(|s| (*s).to_owned())
            .collect();
        let query = format!("MATCH (n:S) WHERE {expression} = 'x' RETURN n.s AS s ORDER BY s");
        assert_eq!(strings(session, &query).await?, values(want), "{query}");
        let query = format!("MATCH (n:S) RETURN {expression} AS v ORDER BY n.s");
        let want = of.iter().map(|s| s.replace(removed, "")).collect();
        assert_eq!(strings(session, &query).await?, values(want), "{query}");
    }
    let query = format!("MATCH (n:S) RETURN n.{} AS v ORDER BY n.s", column.name);
    let want = of.iter().map(|s| s.replace("a(", "")).collect();
    assert_eq!(strings(session, &query).await?, values(want), "{query}");
    Ok(())
}

/// The generated columns of `S` and the expression each holds.
fn columns(db: &Uni) -> Vec<(String, String)> {
    let schema = db.schema().current();
    let mut columns: Vec<_> = schema.properties["S"]
        .iter()
        .filter_map(|(name, meta)| Some((name.clone(), meta.generation_expression.clone()?)))
        .collect();
    columns.sort();
    columns
}

/// The columns the index `name` is on.
fn indexed(db: &Uni, name: &str) -> Vec<String> {
    let schema = db.schema().current();
    let index = schema.indexes.iter().find(|index| index.name() == name);
    index
        .map(|index| index.properties().iter().map(ToString::to_string).collect())
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_expression_index_keeps_its_column() -> Result<()> {
    for column in [RELEASED, TAKEN] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("store");
        stored(&path, column).await?;
        let recorded = vec![(column.name.to_owned(), column.expression.to_owned())];

        // Writable, over buffered and flushed rows.
        let db = open(&path).await?;
        let session = db.session();
        write(&session, "CREATE (:S {s: 'a(x'}), (:S {s: 'A(x'})").await?;
        answers(&session, column, &["A(x", "a(x"]).await?;
        db.flush().await?;
        answers(&session, column, &["A(x", "a(x"]).await?;
        write(&session, "MATCH (n:S {s: 'A(x'}) SET n.s = 'A(a(x'").await?;
        answers(&session, column, &["A(a(x", "a(x"]).await?;
        assert_eq!(columns(&db), recorded);
        drop(session);
        db.shutdown().await?;

        // Read-only, where nothing can be migrated.
        let db = Uni::open(path.to_string_lossy())
            .read_only()
            .build()
            .await?;
        answers(&db.session(), column, &["A(a(x", "a(x"]).await?;
        assert_eq!(columns(&db), recorded);
        db.shutdown().await?;

        // Through a fork, which writes the column as well.
        let db = open(&path).await?;
        let fork = db.session().fork("f").await?;
        write(&fork, "CREATE (:S {s: 'x'})").await?;
        answers(&fork, column, &["A(a(x", "a(x", "x"]).await?;
        fork.flush().await?;
        answers(&fork, column, &["A(a(x", "a(x", "x"]).await?;
        answers(&db.session(), column, &["A(a(x", "a(x"]).await?;
        drop(fork);
        db.shutdown().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_a_new_expression_gets_a_new_column() -> Result<()> {
    for (column, new) in [
        (RELEASED, TAKEN.name.to_owned()),
        (TAKEN, format!("{}_2", TAKEN.name)),
    ] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("store");
        stored(&path, column).await?;
        let db = open(&path).await?;
        let session = db.session();
        write(&session, "CREATE (:S {s: 'a(x'})").await?;
        db.flush().await?;

        let declare = |name: &str, expression: &str| {
            format!("CREATE INDEX {name} FOR (n:S) ON ({expression})")
        };
        // The first index again, and another on its expression.
        write(&session, &declare("lower_a", LOWER)).await?;
        write(
            &session,
            &declare("again", &LOWER.replace("replace", "REPLACE")),
        )
        .await?;
        assert_eq!(indexed(&db, "lower_a"), [column.name]);
        assert_eq!(indexed(&db, "again"), [column.name]);
        assert_eq!(columns(&db).len(), 1);

        // The second is on the column of the first until it is made again.
        let refused = write(&session, &declare("upper_a", UPPER)).await;
        let message = format!("{:#}", refused.expect_err("the name is taken"));
        assert!(message.contains("already exists"), "{message}");
        assert_eq!(columns(&db).len(), 1, "a refused index adds no column");
        write(&session, "DROP INDEX upper_a").await?;
        write(&session, &declare("upper_a", UPPER)).await?;
        assert_eq!(indexed(&db, "upper_a"), [new.as_str()]);
        let mut want = vec![
            (column.name.to_owned(), column.expression.to_owned()),
            (new.clone(), "replace(s, 'A(', '')".to_owned()),
        ];
        want.sort();
        assert_eq!(columns(&db), want);

        write(&session, "CREATE (:S {s: 'A(x'})").await?;
        let held = format!("MATCH (n:S {{s: 'A(x'}}) RETURN n.{new} AS v");
        for flushed in [false, true] {
            if flushed {
                db.flush().await?;
            }
            answers(&session, column, &["A(x", "a(x"]).await?;
            assert_eq!(
                strings(&session, &held).await?,
                [Value::String("x".to_owned())],
                "flushed={flushed}"
            );
        }
        drop(session);
        db.shutdown().await?;
    }
    Ok(())
}
