// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Which compacted edge holds a key is answered from memory. The answer has to
//! follow every way an edge or its key can come, change and go.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_common::core::id::Vid;
use uni_db::api::bulk::EdgeData;
use uni_db::{Session, Uni, UniConfig, Value};

use super::{scalar, write};

const SCHEMA: [&str; 4] = [
    "CREATE LABEL N (k INT)",
    "CREATE EDGE TYPE R (n INT, id STRING, day DATE) FROM N TO N",
    "CREATE CONSTRAINT rid ON ()-[r:R]-() ASSERT r.id IS UNIQUE",
    "CREATE (:N {k: 1})",
];

fn create(id: &str) -> String {
    format!("MATCH (a:N {{k: 1}}) CREATE (a)-[:R {{id: '{id}'}}]->(a)")
}

async fn try_write(session: &Session, cypher: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(cypher).await?;
    tx.commit().await?;
    Ok(())
}

async fn compacted() -> Result<Uni> {
    let db = Uni::in_memory()
        .config(UniConfig {
            disable_fork_sweeper: true,
            disable_fork_index_builder: true,
            ..UniConfig::default()
        })
        .build()
        .await?;
    write(&db, &SCHEMA).await?;
    write(&db, &[&create("a")]).await?;
    db.flush().await?;
    write(&db, &["VACUUM"]).await?;
    Ok(db)
}

/// Edges written before their type was declared are in the main edge table
/// alone, and hold their keys like any other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn edges_older_than_their_type_hold_their_keys() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(&db, &["CREATE LABEL N (k INT)", "CREATE (:N {k: 1})"]).await?;
    write(&db, &[&create("a")]).await?;
    db.flush().await?;
    write(&db, &SCHEMA[1..3]).await?;
    write(&db, &[&create("a")]).await.expect_err("'a' is held");
    write(&db, &[&create("b")]).await?;
    Ok(())
}

/// A key given up by a compacted edge is free, one it took is held, whether the
/// change is flushed, compacted, or neither.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_compacted_edge_changes_its_key() -> Result<()> {
    let mut wrong = Vec::new();
    for change in [
        "MATCH ()-[r:R]->() SET r.id = 'b'",
        "MATCH ()-[r:R]->() REMOVE r.id",
        "MATCH ()-[r:R]->() DELETE r",
    ] {
        for stage in ["unflushed", "flushed", "compacted"] {
            let db = compacted().await?;
            write(&db, &[&create("a")]).await.expect_err("'a' is held");
            write(&db, &[change]).await?;
            if stage != "unflushed" {
                db.flush().await?;
            }
            if stage == "compacted" {
                write(&db, &["VACUUM"]).await?;
            }
            if change.contains("'b'") && write(&db, &[&create("b")]).await.is_ok() {
                wrong.push(format!("{change}, {stage}: 'b' is held"));
            }
            if let Err(e) = write(&db, &[&create("a")]).await {
                wrong.push(format!("{change}, {stage}: 'a' is free: {e}"));
            }
            if write(&db, &[&create("a")]).await.is_ok() {
                wrong.push(format!("{change}, {stage}: 'a' is held again"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Within one transaction two edges can swap a key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_key_moves_between_edges_in_one_transaction() -> Result<()> {
    let db = compacted().await?;
    write(
        &db,
        &[
            "MATCH (a:N) CREATE (a)-[:R {n: 2, id: 'z'}]->(a)",
            "MATCH ()-[r:R {id: 'a'}]->() SET r.id = null",
            "MATCH ()-[r:R {n: 2}]->() SET r.id = 'a'",
        ],
    )
    .await?;
    write(&db, &[&create("a")]).await.expect_err("'a' is held");
    write(&db, &[&create("z")]).await?;
    Ok(())
}

/// A bulk load's edges are found however they were loaded: with the constraint
/// checked or not, and before anything asked for the keys.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bulk_loaded_edges_hold_their_keys() -> Result<()> {
    let mut wrong = Vec::new();
    for validate in [true, false] {
        for asked_before in [false, true] {
            let db = compacted().await?;
            if asked_before {
                write(&db, &[&create("x")]).await?;
            }
            let Value::Int(vid) = scalar(&db, "MATCH (n:N) RETURN id(n)").await? else {
                anyhow::bail!("id")
            };
            let vid = Vid::new(vid as u64);
            let tx = db.session().tx().await?;
            let mut bulk = tx.bulk_writer().validate_constraints(validate).build()?;
            let props = HashMap::from([("id".to_string(), Value::String("b".into()))]);
            bulk.insert_edges("R", vec![EdgeData::new(vid, vid, props)])
                .await?;
            bulk.commit().await?;
            tx.commit().await?;
            for stage in ["loaded", "compacted"] {
                if stage == "compacted" {
                    write(&db, &["VACUUM"]).await?;
                }
                if write(&db, &[&create("b")]).await.is_ok() {
                    wrong.push(format!(
                        "validated {validate}, asked before {asked_before}, {stage}"
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "duplicate accepted:\n{}",
        wrong.join("\n")
    );
    Ok(())
}

/// A constraint declared over compacted edges holds from then on, and over
/// duplicates is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_constraint_declared_over_compacted_edges() -> Result<()> {
    let db = compacted().await?;
    let day = "date('2020-01-01')";
    write(
        &db,
        &[&format!("MATCH ()-[r:R {{id: 'a'}}]->() SET r.day = {day}")],
    )
    .await?;
    db.flush().await?;
    write(&db, &["VACUUM"]).await?;
    let declare = "CREATE CONSTRAINT ron ON ()-[r:R]-() ASSERT r.day IS UNIQUE";
    let again = format!("MATCH (a:N) CREATE (a)-[:R {{day: {day}}}]->(a)");
    write(&db, &[declare]).await?;
    write(&db, &[&again]).await.expect_err("the date is held");
    write(&db, &["DROP CONSTRAINT ron", &again]).await?;
    write(&db, &[declare])
        .await
        .expect_err("two edges have the date");
    Ok(())
}

/// A fork holds the keys it inherited, and its own; primary does not see them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_holds_inherited_and_own_keys() -> Result<()> {
    let db = compacted().await?;
    let session = db.session();
    for round in ["created", "reopened"] {
        let fork = session.fork("f").await?;
        try_write(&fork, &create("a"))
            .await
            .expect_err("inherited key");
        if round == "created" {
            try_write(&fork, &create("b")).await?;
            fork.flush().await?;
        }
        try_write(&fork, &create("b"))
            .await
            .expect_err("the fork's own key");
        drop(fork);
    }
    try_write(&session, &create("b")).await?;
    Ok(())
}
