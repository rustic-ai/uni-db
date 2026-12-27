// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A relationship needs two nodes, so a null endpoint is an error.
//!
//! `WITH null AS a CREATE (a)-[:T]->(b)` took the null for a variable nobody
//! had bound and created an empty node for it. An `OPTIONAL MATCH` that found
//! nothing did the same, so a missing node became a new one without a label.
//! openCypher has no conformance scenario for this; the reference
//! implementation refuses the statement, for `MERGE` too.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{Session, Uni, UniError};

/// Statements with a null endpoint. `:Nope` matches nothing, `:A {k: 2}`
/// neither.
const NULL_ENDPOINTS: &[&str] = &[
    "WITH null AS a CREATE (a)-[:T]->(b)",
    "WITH null AS b CREATE (a)-[:T]->(b)",
    "WITH null AS a CREATE (a)<-[:T]-(b:B {k: 1})",
    "WITH null AS a, null AS b CREATE (a)-[:T]->(b)",
    "WITH null AS m CREATE (:B)-[:T]->(m)-[:T]->(:B)",
    "WITH null AS m CREATE (:B)-[:T]->(:B), (:B)-[:T]->(m)",
    "WITH null AS a CREATE (:B) CREATE (a)-[:T]->(:B)",
    "WITH null AS a CREATE p = (a)-[:T]->(b) RETURN p",
    "OPTIONAL MATCH (a:Nope) CREATE (a)-[:T]->(b:B)",
    "OPTIONAL MATCH (a:Nope) CREATE (b:B)-[:T]->(a)",
    "OPTIONAL MATCH (a:Nope) CREATE (a)-[r:T {w: 1}]->(b:B) RETURN a, r, b",
    "OPTIONAL MATCH (a:Nope) WITH a AS c CREATE (c)-[:T]->(:B)",
    "UNWIND [1, 2] AS k OPTIONAL MATCH (a:A {k: k}) CREATE (a)-[:T]->(:B)",
    "OPTIONAL MATCH (a:Nope) FOREACH (x IN [1] | CREATE (a)-[:T]->(:B))",
    "OPTIONAL MATCH (a:Nope) CALL { WITH a CREATE (a)-[:T]->(b:B) RETURN b } RETURN b",
    "MATCH (d:A) OPTIONAL MATCH (a:Nope) CREATE (d)-[:T]->(a)",
    "WITH null AS a MERGE (a)-[:T]->(b)",
    "WITH null AS a MERGE (a)-[:T]->(b:B)",
    "WITH null AS a MERGE (b:B {k: 1})-[:T]->(a)",
    "WITH null AS a MERGE (b:New {k: 1})-[:T]->(a)",
    "OPTIONAL MATCH (a:Nope) MERGE (a)-[:T]->(b:B)",
    "OPTIONAL MATCH (a:Nope) MERGE (b:B)-[:T]->(a)",
    "OPTIONAL MATCH (a:Nope) MERGE (b:B)-[:T]-(a)",
    "MATCH (d:A) OPTIONAL MATCH (a:Nope) MERGE (d)-[:T]->(a)",
    "MATCH (d:A) OPTIONAL MATCH (a:Nope) MERGE (a)-[:T]->(d)",
    "MATCH (d:A) OPTIONAL MATCH (a:Nope) MERGE (d)-[r:T]->(a) ON CREATE SET r.w = 1",
    "UNWIND [1, 2] AS k OPTIONAL MATCH (a:A {k: k}) MERGE (a)-[:T]->(b:B {k: k})",
    "OPTIONAL MATCH (a:Nope) FOREACH (x IN [1] | MERGE (a)-[:T]->(:B {k: 1}))",
];

/// Without a schema, or with one that declares everything the statements use.
async fn graph(declared: bool, flushed: bool) -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    if declared {
        let mut schema = db.schema();
        for label in ["A", "B", "New"] {
            schema = schema
                .label(label)
                .property_nullable("k", uni_db::DataType::Int64)
                .done();
        }
        schema
            .edge_type("T", &["A", "B", "New"], &["A", "B", "New"])
            .property_nullable("w", uni_db::DataType::Int64)
            .apply()
            .await?;
    }
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:A {k: 1})-[:T]->(:B {k: 1})").await?;
    tx.commit().await?;
    if flushed {
        db.flush().await?;
    }
    Ok(db)
}

async fn contents(s: &Session) -> Result<Vec<String>> {
    let mut all = Vec::new();
    for q in [
        "MATCH (n) RETURN labels(n) AS l, n.k AS k",
        "MATCH (a)-[r]->(b) RETURN labels(a) AS a, type(r) AS t, labels(b) AS b",
    ] {
        let rows = s.query(q).await?;
        all.extend(rows.rows().iter().map(|r| format!("{:?}", r.values())));
    }
    all.sort();
    Ok(all)
}

/// Runs every statement on `s`: at once, and in a transaction that commits
/// what is left of it. Describes each that is not refused with a type error,
/// or that leaves something behind.
async fn accepted(s: &Session, at: &str) -> Result<Vec<String>> {
    let mut wrong = Vec::new();
    let before = contents(s).await?;
    for statement in NULL_ENDPOINTS {
        let outcome = s.run(*statement).await.map(|_| ());
        if !matches!(outcome, Err(UniError::Type { .. })) {
            wrong.push(format!("{at}: {statement}: {outcome:?}"));
        }
        let tx = s.tx().await?;
        let in_tx = tx.execute(statement).await.map(|_| ());
        let committed = tx.commit().await.map(|_| ());
        if !matches!(in_tx, Err(UniError::Type { .. })) {
            wrong.push(format!("{at}, in a transaction: {statement}: {in_tx:?}"));
        }
        let after = contents(s).await?;
        if after != before {
            wrong.push(format!(
                "{at}: {statement} left {after:?} (commit: {committed:?})"
            ));
            return Ok(wrong);
        }
    }
    Ok(wrong)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_null_endpoint_is_refused_and_leaves_nothing() -> Result<()> {
    let mut wrong = Vec::new();
    for declared in [false, true] {
        for flushed in [false, true] {
            let db = graph(declared, flushed).await?;
            let at = format!("declared {declared}, flushed {flushed}");
            wrong.extend(accepted(&db.session(), &at).await?);
            let fork = db.session().fork("f").await?;
            wrong.extend(accepted(&fork, &format!("{at}, fork")).await?);
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// What the refusal must not take with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rows_without_a_null_endpoint_are_written() -> Result<()> {
    for declared in [false, true] {
        for statement in [
            "UNWIND [1, 2] AS k OPTIONAL MATCH (a:A {k: k}) WITH a WHERE a IS NOT NULL \
             CREATE (a)-[:T]->(:B {k: 7})",
            "OPTIONAL MATCH (a:A {k: 1}) CREATE (a)-[:T]->(:B {k: 7})",
            "OPTIONAL MATCH (a:A {k: 1}) MERGE (a)-[:T]->(:B {k: 7})",
            "OPTIONAL MATCH (a:Nope) CREATE (:A {k: 1})-[:T]->(:B {k: 7})",
            "OPTIONAL MATCH (a:Nope) WITH a, 7 AS k CREATE (:A {k: 1})-[:T]->(:B {k: k})",
            // No row, so nothing to refuse.
            "MATCH (a:A) MATCH (n:B) WHERE n.k = 1 CREATE (a)-[:T]->(:B {k: 7}) WITH a \
             MATCH (z:Nope) CREATE (z)-[:T]->(a)",
        ] {
            let db = graph(declared, false).await?;
            db.session().run(statement).await?;
            let found = db
                .session()
                .query("MATCH (:A {k: 1})-[:T]->(b:B {k: 7}) RETURN count(b) AS c")
                .await?;
            assert_eq!(found.rows()[0].get::<i64>("c")?, 1, "{statement}");
        }
    }
    Ok(())
}

/// A name that holds a null is taken: no relationship is created under it,
/// and none is left out in silence.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_null_names_no_new_element() -> Result<()> {
    let db = graph(false, false).await?;
    let s = db.session();
    let before = contents(&s).await?;
    for statement in [
        "WITH null AS r CREATE (:A)-[r:T]->(:B)",
        "OPTIONAL MATCH (:Nope)-[r]->() CREATE (:A)-[r:T]->(:B)",
        "OPTIONAL MATCH (:Nope)-[r]->() MERGE (:A)-[r:T]->(:B)",
        "WITH null AS n CREATE (n)",
        "WITH null AS n CREATE (n:A)",
        "WITH null AS n MERGE (n)",
        "WITH null AS n MERGE (n:A)",
        "WITH null AS n CREATE (n:A)-[:T]->(:B)",
    ] {
        let outcome = s.run(statement).await.map(|_| ());
        assert!(outcome.is_err(), "{statement}");
        assert_eq!(contents(&s).await?, before, "{statement}");
    }
    Ok(())
}
