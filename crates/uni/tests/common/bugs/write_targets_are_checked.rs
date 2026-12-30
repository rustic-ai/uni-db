// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A write whose target cannot be written is refused, never skipped.
//!
//! `SET z.x = 1` of a variable no clause binds, `SET n.a.b = 1` into a map a
//! property holds and `CREATE (a)-[:T $p]->(b)` with a `$p` that is no map each
//! reported success and wrote nothing. A name must be bound before it is used
//! (Set1 \[9\], Delete5 \[8\]), only a node or a relationship has properties to
//! set, and properties are given as a map.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(write_targets_are_checked)'

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Session, Uni, Value};

async fn database() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("M")
        .property_nullable("i", DataType::Int64)
        .property_nullable("k", DataType::Int64)
        .property_nullable("a", DataType::CypherValue)
        .label("N")
        .property_nullable("i", DataType::Int64)
        .edge_type("R", &["M"], &["N"])
        .property_nullable("z", DataType::Int64)
        .apply()
        .await?;
    db.session()
        .run("CREATE (:M {i: 5, a: {b: 0}})-[:R {z: 1}]->(:N {i: 6})")
        .await?;
    Ok(db)
}

/// Everything the store holds, as sorted text.
async fn contents(session: &Session) -> Result<Vec<String>> {
    let mut all = Vec::new();
    for query in [
        "MATCH (n) RETURN labels(n) AS l, properties(n) AS p",
        "MATCH ()-[r]->() RETURN type(r) AS l, properties(r) AS p",
    ] {
        for row in session.query(query).await?.rows() {
            let [label, Value::Map(properties)] = row.values() else {
                anyhow::bail!("{query}: properties are no map");
            };
            let mut properties: Vec<_> = properties
                .iter()
                .map(|(k, v)| match v {
                    Value::Map(m) => {
                        let mut entries: Vec<_> = m.iter().collect();
                        entries.sort_by_key(|(k, _)| *k);
                        format!("{k}: {entries:?}")
                    }
                    v => format!("{k}: {v:?}"),
                })
                .collect();
            properties.sort();
            all.push(format!("{label:?} {properties:?}"));
        }
    }
    all.sort();
    Ok(all)
}

/// Runs each write on its own and expects its refusal, with `detail` in the
/// error and the store as it was.
async fn all_refused(writes: &[&str], detail: &str) -> Result<()> {
    let db = database().await?;
    let session = db.session();
    let before = contents(&session).await?;
    let mut wrong = Vec::new();
    for write in writes {
        match session.run(*write).await {
            Ok(_) => wrong.push(format!("{write}: accepted")),
            Err(e) => {
                let error = format!("{e:#}");
                if !error.contains(detail) {
                    wrong.push(format!("{write}: {error}"));
                }
            }
        }
        let after = contents(&session).await?;
        assert_eq!(after, before, "{write} changed the store");
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// Set1 \[9\]: a name no clause binds is an error at compile time, whether or
/// not a row reaches the write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_no_clause_binds_is_no_target() -> Result<()> {
    all_refused(
        &[
            "MATCH (n:M) SET z.x = 1",
            "MATCH (n:M) SET z:Foo",
            "MATCH (n:M) SET z += {x: 1}",
            "MATCH (n:M) SET z = {x: 1}",
            "MATCH (n:M) SET n.k = 1, z.x = 1",
            "MATCH (n:M) REMOVE z.x",
            "MATCH (n:M) REMOVE z:Foo",
            "MATCH (n:M) REMOVE n.i, z.x",
            "MATCH (n:M) DELETE z",
            // The `WITH` ends the name.
            "MATCH (n:M) WITH n.i AS i SET n.i = 7",
            "MATCH (n:M) WITH n.i AS i REMOVE n.i",
            "MATCH (n:M) FOREACH (x IN [1] | SET z.x = x)",
            "MATCH (n:M) FOREACH (x IN [1] | SET z:Foo)",
            "MATCH (n:M) FOREACH (x IN [1] | SET z += {x: 1})",
            "MATCH (n:M) FOREACH (x IN [1] | REMOVE z.x)",
            "MATCH (n:M) FOREACH (x IN [1] | REMOVE z:Foo)",
            "MATCH (n:M) FOREACH (x IN [1] | DELETE z)",
            // No node has the label, so no row reaches it.
            "MATCH (n:Nothing) SET z.x = 1",
            "MATCH (n:Nothing) REMOVE z.x",
        ],
        "UndefinedVariable",
    )
    .await
}

/// Only a node or a relationship has properties to set: a part of the value a
/// property holds is none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_part_of_a_property_is_no_target() -> Result<()> {
    all_refused(
        &[
            "MATCH (n:M) SET n.a.b = 1",
            "MATCH (n:M) SET n.a.b = null",
            "MATCH (n:M) SET n.k.b = 1",
            "MATCH (n:M) SET n.k = 1, n.a.b = 5",
            "MATCH (n:M) REMOVE n.a.b",
            "MATCH (n:M) REMOVE n.i, n.a.b",
            "MATCH (:M)-[r:R]->() SET r.z.q = 1",
            "MATCH (:M)-[r:R]->() REMOVE r.z.q",
            // The value is not looked at before the target is judged.
            "MATCH (n:M) SET n.a.b = 1 / 0",
            "MERGE (x:M {i: 5}) ON MATCH SET x.a.b = 1",
            "MERGE (x:M {i: 8}) ON CREATE SET x.a.b = 1",
            "MATCH (n:M) FOREACH (x IN [1] | SET n.a.b = x)",
            "MATCH (n:M) FOREACH (x IN [1] | REMOVE n.a.b)",
            "MATCH (n:M) CALL { WITH n SET n.a.b = 4 } RETURN 1 AS v",
        ],
        "InvalidArgumentType",
    )
    .await
}

/// The properties of a pattern are a map, for a relationship as for a node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn properties_that_are_no_map_are_refused() -> Result<()> {
    let db = database().await?;
    let session = db.session();
    let before = contents(&session).await?;
    let mut wrong = Vec::new();
    for write in [
        "CREATE (:M $p)",
        "MATCH (a:M), (b:N) CREATE (a)-[:R $p]->(b)",
        "MATCH (a:M), (b:N) CREATE (b)<-[r:R $p]-(a)",
        "CREATE (:M {i: 1})-[:R $p]->(:N {i: 2})",
        "MATCH (a:M), (b:N) FOREACH (x IN [1] | CREATE (a)-[:R $p]->(b))",
    ] {
        for value in [
            Value::Int(5),
            Value::String("x".into()),
            Value::List(vec![Value::Int(1)]),
            Value::Null,
        ] {
            let tx = session.tx().await?;
            let written = tx.execute_with(write).param("p", value.clone()).run().await;
            if written.is_ok() {
                wrong.push(format!("{write} with {value:?}: accepted"));
                tx.rollback();
            }
        }
    }
    assert_eq!(contents(&session).await?, before);
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// What the checks must keep accepting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_target_that_can_be_written_is_written() -> Result<()> {
    let db = database().await?;
    let session = db.session();
    for (write, read, want) in [
        ("MATCH (n:M) SET n.k = 1", "MATCH (n:M) RETURN n.k AS v", 1),
        (
            "MATCH (n:M) WITH n AS m SET m.k = 2",
            "MATCH (n:M) RETURN n.k AS v",
            2,
        ),
        (
            "MATCH (:M)-[r:R]->() SET r.z = 3",
            "MATCH ()-[r:R]->() RETURN r.z AS v",
            3,
        ),
        (
            "MATCH (n:M) SET n.a = {b: 4}",
            "MATCH (n:M) RETURN n.a.b AS v",
            4,
        ),
        (
            "MATCH (n:M) FOREACH (x IN [n] | SET x.k = 5)",
            "MATCH (n:M) RETURN n.k AS v",
            5,
        ),
        (
            "MATCH (n:M) FOREACH (x IN [1] | CREATE (c:N {i: 60}) SET c.i = 61)",
            "MATCH (n:N) WHERE n.i = 61 RETURN count(n) AS v",
            1,
        ),
        (
            "MATCH (n:M) SET n:Extra REMOVE n:Extra REMOVE n.k",
            "MATCH (n:M) WHERE n.k IS NULL AND NOT n:Extra RETURN count(n) AS v",
            1,
        ),
        // Set1 [8]: a null target is no target, and no error.
        (
            "OPTIONAL MATCH (n:Zip) SET n.x = 1",
            "MATCH (n) WHERE n.x IS NOT NULL RETURN count(n) AS v",
            0,
        ),
    ] {
        let tx = session.tx().await?;
        tx.execute(write).await?;
        let got: i64 = tx.query(read).await?.rows()[0].get("v")?;
        assert_eq!(got, want, "{write}");
        tx.rollback();
    }

    let properties = Value::Map([("z".to_string(), Value::Int(7))].into_iter().collect());
    let tx = session.tx().await?;
    tx.execute_with("MATCH (a:M), (b:N) CREATE (a)-[:R $p]->(b)")
        .param("p", properties)
        .run()
        .await?;
    let got: i64 = tx
        .query("MATCH ()-[r:R]->() WHERE r.z = 7 RETURN count(r) AS v")
        .await?
        .rows()[0]
        .get("v")?;
    assert_eq!(got, 1);
    tx.rollback();
    Ok(())
}
