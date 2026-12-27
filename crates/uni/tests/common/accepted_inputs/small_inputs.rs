// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Smaller inputs that were accepted and dropped.
//!
//! - `REMOVE n:A|B`: the `|` was dropped (it removed both labels), while
//!   `SET n:A|B` was refused.
//! - `toUpper(DISTINCT x)`: DISTINCT on a scalar function was ignored.
//! - `CREATE (n:L WHERE ..)`: the pattern predicate was ignored.
//! - `apply_with(..).allow_stale().max_version_gap(n)`: the gap was ignored.
//! - `locy_with(..).timeout(t).with_config(c)`: the config replaced `t`.
//! - Re-declaring a label or edge type with a new description kept the old one.

use std::time::Duration;

use anyhow::Result;
use uni_db::locy::{DerivedFactSet, LocyConfig};
use uni_db::{DataType, Uni, UniError};

use super::text;

async fn run(db: &Uni, stmt: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(stmt).await?;
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn remove_label_alternation_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    run(&db, "CREATE (:A:B {k: 1})").await?;
    let err = run(&db, "MATCH (n {k: 1}) REMOVE n:A|B")
        .await
        .expect_err("`|` in REMOVE must be refused as it is in SET");
    assert!(text(&err).contains('|'), "{}", text(&err));
    let res = db
        .session()
        .query("MATCH (n {k: 1}) RETURN labels(n) AS l")
        .await?;
    assert_eq!(res.len(), 1);
    Ok(())
}

#[tokio::test]
async fn distinct_on_a_scalar_function_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let err = db
        .session()
        .query("RETURN toUpper(DISTINCT 'a') AS x")
        .await
        .expect_err("DISTINCT applies to aggregates only");
    let msg = text(&err);
    assert!(msg.contains("DISTINCT") && msg.contains("toUpper"), "{msg}");
    // DISTINCT on an aggregate keeps working.
    let res = db
        .session()
        .query("UNWIND [1, 1, 2] AS x RETURN count(DISTINCT x) AS c")
        .await?;
    assert_eq!(res.rows()[0].get::<i64>("c")?, 2);
    Ok(())
}

#[tokio::test]
async fn create_pattern_where_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let err = run(&db, "CREATE (n:Person WHERE n.age > 1)")
        .await
        .expect_err("a pattern predicate in CREATE must be refused");
    assert!(text(&err).contains("WHERE"), "{}", text(&err));
    let res = db
        .session()
        .query("MATCH (n:Person) RETURN count(n) AS c")
        .await?;
    assert_eq!(res.rows()[0].get::<i64>("c")?, 0, "nothing was created");
    Ok(())
}

/// A derived fact set evaluated one commit behind the transaction applying it.
async fn stale_derived() -> Result<(Uni, DerivedFactSet)> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:Person {name: 'Alice'})-[:KNOWS]->(:Person {name: 'Bob'})")
        .await?;
    tx.commit().await?;
    let result = session
        .locy(
            "CREATE RULE inferred AS \
             MATCH (a:Person)-[:KNOWS]->(b:Person) \
             DERIVE (a)-[:INFERRED]->(b) \
             DERIVE inferred",
        )
        .await?;
    let derived = result
        .derived_fact_set
        .clone()
        .expect("DERIVE collects a fact set");
    let tx = session.tx().await?;
    tx.execute("CREATE (:Person {name: 'Carol'})").await?;
    tx.commit().await?;
    Ok((db, derived))
}

#[tokio::test]
async fn apply_staleness_setters_last_call_wins() -> Result<()> {
    let (db, derived) = stale_derived().await?;
    let session = db.session();
    let tx = session.tx().await?;
    // `max_version_gap(0)` after `allow_stale()` asks for a fresh apply.
    let got = tx
        .apply_with(derived.clone())
        .allow_stale()
        .max_version_gap(0)
        .run()
        .await;
    assert!(
        matches!(got, Err(UniError::StaleDerivedFacts { .. })),
        "the later max_version_gap(0) must apply, got {got:?}"
    );
    // And `allow_stale()` after a gap bound lifts it.
    tx.apply_with(derived)
        .max_version_gap(0)
        .allow_stale()
        .run()
        .await?;
    tx.rollback();
    Ok(())
}

#[tokio::test]
async fn locy_setters_survive_a_later_with_config() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("UNWIND range(1, 300) AS i CREATE (:Seed {id: i})")
        .await?;
    tx.commit().await?;
    let program = "CREATE RULE pairs AS MATCH (a:Seed), (b:Seed) \
                   WHERE a.id < b.id YIELD KEY a, KEY b\n\
                   QUERY pairs RETURN count(*) AS c";
    // Control: the program completes under the default budget.
    db.session().locy(program).await?;
    let got = db
        .session()
        .locy_with(program)
        .timeout(Duration::from_millis(1))
        .with_config(LocyConfig::default())
        .run()
        .await;
    assert!(
        matches!(got, Err(UniError::Timeout { .. })),
        "the explicit timeout must survive with_config, got {got:?}"
    );
    Ok(())
}

#[tokio::test]
async fn redeclaring_with_a_new_description_updates_it() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Person")
        .description("first")
        .property("name", DataType::String)
        .apply()
        .await?;
    db.schema()
        .label("Person")
        .description("second")
        .property("name", DataType::String)
        .apply()
        .await?;
    let schema = db.schema_manager().schema();
    assert_eq!(
        schema.labels["Person"].description.as_deref(),
        Some("second"),
        "the re-declared description must be stored"
    );
    Ok(())
}
