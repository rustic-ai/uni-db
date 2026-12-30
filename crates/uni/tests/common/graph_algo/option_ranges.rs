// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An option of an algorithm that is out of its range, or unknown, is refused.
//!
//! Each value below was accepted: some were replaced by a default, some were
//! ignored, and some gave numbers without a meaning, such as PageRank scores
//! of 1e11. The refusal is `UniError::InvalidArgument`, as for the options in
//! `config_refusal`.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, UniError};

/// A ring of four nodes with one chord, and the id of a node.
async fn ring() -> Result<(Uni, i64)> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property("i", DataType::Int64)
        .edge_type("R", &["N"], &["N"])
        .apply()
        .await?;
    db.session()
        .run(
            "CREATE (a:N {i: 0}), (b:N {i: 1}), (c:N {i: 2}), (d:N {i: 3}), \
             (a)-[:R]->(b), (b)-[:R]->(c), (c)-[:R]->(d), (d)-[:R]->(a), (a)-[:R]->(c)",
        )
        .await?;
    let id = db
        .session()
        .query("MATCH (n:N {i: 0}) RETURN id(n) AS id")
        .await?;
    let id = id.rows()[0].get::<i64>("id")?;
    Ok((db, id))
}

/// Calls with an ordinary value of each option.
fn accepted(a: i64) -> Vec<String> {
    vec![
        "betweenness(['N'], ['R'], true, 2)".to_string(),
        "pageRank(['N'], ['R'], 0.5, 50)".to_string(),
        "randomWalk(['N'], ['R'], 3, 1, null, 0.5, 2.0)".to_string(),
        "gcoverlap('jaccard', 'adjacent', 5)".to_string(),
        "gcoverlap('jaccard', 'topk', 5)".to_string(),
        format!("gcpagerank({a}, 0.5)"),
        format!("gcpagerank({a}, 0.5, {{nodeLabels: ['N'], edgeTypes: ['R']}})"),
        format!("gcwalks([{a}], 3, 1)"),
        format!("gcwalks([{a}], 3, 1, 0.5, 2.0, 7)"),
    ]
}

/// The same with a value that means nothing.
fn refused(a: i64) -> Vec<String> {
    vec![
        "betweenness(['N'], ['R'], true, 0)".to_string(),
        "pageRank(['N'], ['R'], 2.0, 50)".to_string(),
        "pageRank(['N'], ['R'], -1.0, 50)".to_string(),
        "randomWalk(['N'], ['R'], 3, 1, null, 0.0, 1.0)".to_string(),
        "randomWalk(['N'], ['R'], 3, 1, null, -2.0, 1.0)".to_string(),
        "randomWalk(['N'], ['R'], 3, 1, null, 1.0, 0.0)".to_string(),
        "randomWalk(['N'], ['R'], 3, 1, null, 1.0, -2.0)".to_string(),
        "gcoverlap('jaccard', 'nope', 5)".to_string(),
        "gcoverlap('jaccard', 'all', 5)".to_string(),
        format!("gcpagerank({a}, 2.0)"),
        format!("gcpagerank({a}, -1.0)"),
        format!("gcpagerank({a}, 0.85, {{maxIterations: 1}})"),
        format!("gcwalks([{a}], -1, 1)"),
        format!("gcwalks([{a}], 3, -1)"),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_option_out_of_its_range_is_refused() -> Result<()> {
    let (db, a) = ring().await?;
    for call in accepted(a) {
        let rows = db.session().query(&format!("CALL uni.algo.{call}")).await;
        assert!(rows.is_ok(), "{call}: {rows:?}");
    }
    let mut wrong = Vec::new();
    for call in refused(a) {
        match db.session().query(&format!("CALL uni.algo.{call}")).await {
            Err(UniError::InvalidArgument { .. }) => {}
            Err(other) => wrong.push(format!("{call}: {other:?}")),
            Ok(rows) => wrong.push(format!("{call}: {} rows", rows.len())),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
