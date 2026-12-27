// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Actor identity on uni's real CRDT write paths (P3 probe).
//!
//! uni never mints a CRDT actor id on a write: Cypher `SET`, the Rust insert
//! APIs and the Python binding all carry a full CRDT state the client built,
//! and merge-on-write joins it with the stored state. The actor ids in that
//! state are whatever the client used (an `ORSet` minted in-process gets a
//! fresh random actor per `new()` / decode; `GCounter` and `VCRegister` take
//! the actor string from the caller). Two handles, two forks or two Python
//! clients therefore share an actor only if their callers pass the same one.
//!
//! These tests pin what happens when they do, through Cypher on one database:
//! - `GCounter`: two writers that both increment under actor `"a"` from the
//!   same read lose an increment (merge takes the per-actor max). Distinct
//!   actors sum. This is the GCounter contract, not a validation gap: no
//!   single payload is invalid.
//! - `VCRegister`: two writers under the same actor write equal clocks with
//!   different values; the antichain keeps both (no write is lost), and
//!   `crdt_values` exposes them.

use anyhow::Result;
use uni_db::{CrdtType, DataType, Uni};

async fn counter_after_two_writers(actor_b: &str) -> Result<u64> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("C")
        .property("id", DataType::Int64)
        .property("n", DataType::Crdt(CrdtType::GCounter))
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(r#"CREATE (:C {id: 1, n: '{"t":"gc","d":{"counts":{"a":5}}}'})"#)
        .await?;
    tx.commit().await?;
    // Both writers read {a: 5} and add 1 under their actor.
    let b_counts = if actor_b == "a" {
        r#"{"a":6}"#.to_string()
    } else {
        format!(r#"{{"a":5,"{actor_b}":1}}"#)
    };
    for counts in [r#"{"a":6}"#.to_string(), b_counts] {
        let tx = db.session().tx().await?;
        tx.execute(&format!(
            r#"MATCH (c:C {{id: 1}}) SET c.n = '{{"t":"gc","d":{{"counts":{counts}}}}}'"#
        ))
        .await?;
        tx.commit().await?;
    }
    let r = db.session().query("MATCH (c:C {id: 1}) RETURN c.n").await?;
    let v: serde_json::Value = r.rows()[0].value("c.n").unwrap().clone().into();
    let crdt = uni_crdt::decode(&v)?.into_inner();
    let uni_crdt::Crdt::GCounter(g) = crdt else {
        anyhow::bail!("expected GCounter, got {}", crdt.type_name());
    };
    Ok(g.value())
}

#[tokio::test]
async fn crdt_actor_identity_shared_gcounter_actor_loses_an_increment() -> Result<()> {
    assert_eq!(
        counter_after_two_writers("b").await?,
        7,
        "distinct actors sum: 5 + 1 + 1"
    );
    assert_eq!(
        counter_after_two_writers("a").await?,
        6,
        "a shared actor keeps the per-actor max, so one increment is lost"
    );
    Ok(())
}

#[tokio::test]
async fn crdt_actor_identity_shared_vcregister_actor_keeps_both_writes() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("R")
        .property("id", DataType::Int64)
        .property("s", DataType::Crdt(CrdtType::VCRegister))
        .apply()
        .await?;
    // Two writers, both under actor "x" at counter 1, with different values.
    for value in ["left", "right"] {
        let tx = db.session().tx().await?;
        if value == "left" {
            tx.execute(&format!(
                r#"CREATE (:R {{id: 1, s: '{{"t":"vr","d":{{"value":"{value}","clock":{{"clocks":{{"x":1}}}}}}}}'}})"#
            ))
            .await?;
        } else {
            tx.execute(&format!(
                r#"MATCH (r:R {{id: 1}}) SET r.s = '{{"t":"vr","d":{{"value":"{value}","clock":{{"clocks":{{"x":1}}}}}}}}'"#
            ))
            .await?;
        }
        tx.commit().await?;
    }
    let r = db
        .session()
        .query("MATCH (r:R {id: 1}) RETURN r.s.d.value AS read, crdt_values(r.s) AS all")
        .await?;
    let read: serde_json::Value = r.rows()[0].value("read").unwrap().clone().into();
    let all: serde_json::Value = r.rows()[0].value("all").unwrap().clone().into();
    assert_eq!(
        all,
        serde_json::json!(["left", "right"]),
        "both writes kept"
    );
    assert_eq!(
        read,
        serde_json::json!("right"),
        "deterministic read: largest canonical JSON"
    );
    Ok(())
}
