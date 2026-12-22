// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A session template's `query_timeout` / `transaction_timeout` apply on every
//! entry point.
//!
//! They were read by `Session::query_with` and `Session::tx_with` only, so
//! `Session::query`, `run`, `locy`, `tx()`, statements inside a transaction
//! and prepared queries ran under the database's 30 s instead.

use std::time::Duration;

use anyhow::Result;
use uni_db::{Session, Uni, UniError};

/// A read that takes far longer than a millisecond.
const SLOW: &str = "UNWIND range(1, 1000000) AS x WITH x WHERE x % 7 = 0 RETURN count(x) AS c";

/// A Locy program over a 300-node cross product: well under a second, far
/// over a millisecond.
const SLOW_LOCY: &str = "CREATE RULE pairs AS MATCH (a:Seed), (b:Seed) \
     WHERE a.id < b.id YIELD KEY a, KEY b\n\
     QUERY pairs RETURN count(*) AS c";

async fn timed_session(db: &Uni) -> Result<Session> {
    let template = db
        .session_template()
        .query_timeout(Duration::from_millis(1))
        .build()?;
    Ok(template.create())
}

fn assert_timed_out<T: std::fmt::Debug>(path: &str, got: uni_db::Result<T>) {
    match got {
        Err(UniError::Timeout { .. }) => {}
        other => panic!("{path}: expected UniError::Timeout, got {other:?}"),
    }
}

async fn seeded() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("UNWIND range(1, 300) AS i CREATE (:Seed {id: i})")
        .await?;
    tx.commit().await?;
    Ok(db)
}

#[tokio::test]
async fn control_slow_query_completes_without_a_template_timeout() -> Result<()> {
    let db = seeded().await?;
    let res = db.session().query(SLOW).await?;
    assert_eq!(res.rows()[0].get::<i64>("c")?, 142_857);
    Ok(())
}

#[tokio::test]
async fn control_slow_locy_completes_without_a_template_timeout() -> Result<()> {
    let db = seeded().await?;
    let res = db.session().locy(SLOW_LOCY).await?;
    assert!(res.incomplete.is_none(), "{:?}", res.incomplete);
    Ok(())
}

#[tokio::test]
async fn template_query_timeout_applies_to_query_and_run() -> Result<()> {
    let db = seeded().await?;
    let session = timed_session(&db).await?;
    assert_timed_out("query_with", session.query_with(SLOW).fetch_all().await);
    assert_timed_out("query", session.query(SLOW).await);
    assert_timed_out("run", session.run(SLOW).await);
    Ok(())
}

#[tokio::test]
async fn template_query_timeout_applies_inside_a_transaction() -> Result<()> {
    let db = seeded().await?;
    let session = timed_session(&db).await?;
    let tx = session.tx().await?;
    assert_timed_out("tx.query", tx.query(SLOW).await);
    drop(tx);
    let tx = session.tx().await?;
    assert_timed_out("tx.query_with", tx.query_with(SLOW).fetch_all().await);
    Ok(())
}

#[tokio::test]
async fn template_query_timeout_applies_to_prepared_queries() -> Result<()> {
    let db = seeded().await?;
    let session = timed_session(&db).await?;
    let prepared = session.prepare(SLOW).await?;
    assert_timed_out("prepared", prepared.execute(&[]).await);
    Ok(())
}

#[tokio::test]
async fn template_query_timeout_applies_to_locy() -> Result<()> {
    let db = seeded().await?;
    let session = timed_session(&db).await?;
    assert_timed_out("locy", session.locy(SLOW_LOCY).await);
    Ok(())
}

#[tokio::test]
async fn explicit_builder_timeout_beats_the_template() -> Result<()> {
    let db = seeded().await?;
    let session = timed_session(&db).await?;
    let res = session
        .query_with(SLOW)
        .timeout(Duration::from_secs(600))
        .fetch_all()
        .await?;
    assert_eq!(res.rows()[0].get::<i64>("c")?, 142_857);
    Ok(())
}

#[tokio::test]
async fn template_transaction_timeout_applies_to_tx() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let template = db
        .session_template()
        .transaction_timeout(Duration::from_millis(1))
        .build()?;
    let session = template.create();
    let tx = session.tx().await?;
    tokio::time::sleep(Duration::from_millis(20)).await;
    match tx.execute("CREATE (:Late)").await {
        Err(UniError::TransactionExpired { .. }) => {}
        other => panic!("tx(): expected TransactionExpired, got {other:?}"),
    }
    Ok(())
}
