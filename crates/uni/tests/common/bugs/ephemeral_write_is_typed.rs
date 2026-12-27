// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A write to an ephemeral entity reaches the caller as
//! `UniError::EphemeralWriteAttempt`.
//!
//! The write executor raised the variant, but the query layer classified the
//! error by its text and reported it as a generic `UniError::Query` ("SET
//! failed: Cannot mutate ephemeral node 0 ..."), so the typed variant (and
//! the Python `UniEphemeralWriteError` it maps to) never reached a caller.

use anyhow::Result;
use uni_db::{Uni, UniError};

#[tokio::test]
async fn a_set_on_an_ephemeral_node_is_typed() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    let err = tx
        .execute("CALL uni.create.vNode(['Tmp'], {}) YIELD node SET node.x = 1")
        .await
        .expect_err("an ephemeral node is return-only");
    assert!(
        matches!(err, UniError::EphemeralWriteAttempt { kind: "node", .. }),
        "expected EphemeralWriteAttempt, got {err:?}"
    );
    Ok(())
}

/// Every write clause refuses an ephemeral node or edge, not only `SET n.p`.
#[tokio::test]
async fn every_write_to_an_ephemeral_entity_is_typed() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let node = "CALL uni.create.vNode(['Tmp'], {x: 0}) YIELD node";
    let edge =
        format!("{node} WITH id(node) AS v CALL uni.create.vEdge(v, 'T', {{x: 0}}, v) YIELD edge");
    for (query, kind) in [
        (format!("{node} SET node = {{x: 1}}"), "node"),
        (format!("{node} SET node += {{x: 1}}"), "node"),
        (format!("{node} SET node:Other"), "node"),
        (format!("{node} REMOVE node.x"), "node"),
        (format!("{node} REMOVE node:Tmp"), "node"),
        (format!("{node} DELETE node"), "node"),
        (format!("{node} DETACH DELETE node"), "node"),
        (format!("{node} CREATE (node)-[:R]->(:S)"), "node"),
        (format!("{node} CREATE (node)<-[:R]-(:S)"), "node"),
        (format!("{node} CREATE (node)-[:R]->(node)"), "node"),
        (format!("{node} MERGE (node)-[:R]->(:S {{k: 1}})"), "node"),
        (format!("{node} MERGE (:S {{k: 1}})-[:R]->(node)"), "node"),
        (
            format!("{node} MERGE (node)-[r:R]->(node) ON CREATE SET r.w = 1"),
            "node",
        ),
        (
            format!("{node} FOREACH (i IN [1] | CREATE (node)-[:R]->(:S))"),
            "node",
        ),
        (
            format!("{node} FOREACH (i IN [1] | MERGE (node)-[:R]->(:S {{k: 1}}))"),
            "node",
        ),
        (
            format!("{node} CALL {{ WITH node CREATE (node)-[:R]->(:S) }}"),
            "node",
        ),
        (
            format!("{node} CALL {{ WITH node MERGE (node)-[:R]->(:S {{k: 1}}) }}"),
            "node",
        ),
        (format!("{edge} SET edge.x = 1"), "edge"),
        (format!("{edge} SET edge = {{x: 1}}"), "edge"),
        (format!("{edge} SET edge += {{x: 1}}"), "edge"),
        (format!("{edge} REMOVE edge.x"), "edge"),
        (format!("{edge} DELETE edge"), "edge"),
    ] {
        let tx = db.session().tx().await?;
        let got = tx.execute(&query).await;
        assert!(
            matches!(
                &got,
                Err(UniError::EphemeralWriteAttempt { kind: k, .. }) if *k == kind
            ),
            "{query}: {got:?}"
        );
    }
    Ok(())
}
