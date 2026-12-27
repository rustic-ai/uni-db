// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The `exists(...)` function form.
//!
//! The openCypher 9 reference defines `exists(property)`: "returns true if the
//! specified property exists in the node, relationship or map". It parsed and
//! then failed at run time with "UDF 'exists' not found". Its pattern form,
//! `exists((a)-->(b))`, is not openCypher 9; it failed the same way, at run
//! time. The property form is honoured now, and every other argument is
//! refused at parse time, naming what to write instead (`EXISTS { ... }` or a
//! bare pattern predicate for a pattern).

use anyhow::Result;
use uni_db::{Uni, UniError, Value};

async fn graph() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:P {name: 'a', surname: 'x'})-[:K]->(:P {name: 'b'}), (:P {name: 'c'})")
        .await?;
    tx.commit().await?;
    Ok(db)
}

fn names(rows: &uni_db::QueryResult) -> Vec<String> {
    let mut out: Vec<String> = rows
        .rows()
        .iter()
        .map(|r| match r.value("name") {
            Some(Value::String(s)) => s.clone(),
            other => panic!("unexpected name {other:?}"),
        })
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn exists_of_a_property_is_true_when_it_is_set() -> Result<()> {
    let db = graph().await?;
    let rows = db
        .session()
        .query("MATCH (n:P) WHERE exists(n.surname) RETURN n.name AS name")
        .await?;
    assert_eq!(names(&rows), vec!["a"]);
    let rows = db
        .session()
        .query("MATCH (n:P) WHERE NOT exists(n.surname) RETURN n.name AS name")
        .await?;
    assert_eq!(names(&rows), vec!["b", "c"]);
    let rows = db
        .session()
        .query("MATCH ()-[r:K]->() RETURN exists(r.since) AS e")
        .await?;
    assert_eq!(rows.rows()[0].value("e"), Some(&Value::Bool(false)));
    let rows = db
        .session()
        .query("WITH {k: 1} AS m RETURN exists(m.k) AS a, exists(m.q) AS b")
        .await?;
    assert_eq!(rows.rows()[0].value("a"), Some(&Value::Bool(true)));
    assert_eq!(rows.rows()[0].value("b"), Some(&Value::Bool(false)));
    Ok(())
}

#[tokio::test]
async fn exists_of_a_pattern_is_refused_at_parse_time() -> Result<()> {
    let db = graph().await?;
    let err = db
        .session()
        .query("MATCH (n:P) WHERE exists((n)-[:K]->()) RETURN n.name AS name")
        .await
        .expect_err("exists(<pattern>) is not openCypher and must be refused");
    assert!(
        matches!(err, UniError::Parse { .. }),
        "expected a parse error, got {err:?}"
    );
    let msg = err.to_string();
    assert!(msg.contains("EXISTS {"), "{msg}");
    Ok(())
}

#[tokio::test]
async fn exists_of_anything_else_is_refused_at_parse_time() -> Result<()> {
    let db = graph().await?;
    for q in [
        "RETURN exists(1) AS e",
        "MATCH (n:P) RETURN exists(n) AS e",
        "MATCH (n:P) RETURN exists(n.name, n.surname) AS e",
        "MATCH (n:P) RETURN exists(n['name']) AS e",
    ] {
        let err = db
            .session()
            .query(q)
            .await
            .expect_err(&format!("{q}: must be refused"));
        assert!(
            matches!(err, UniError::Parse { .. }),
            "{q}: expected a parse error, got {err:?}"
        );
        assert!(err.to_string().contains("exists("), "{q}: {err}");
    }
    Ok(())
}
