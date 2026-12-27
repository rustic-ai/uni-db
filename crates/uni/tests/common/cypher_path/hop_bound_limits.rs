// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Hop bounds larger than the path automaton can number.
//!
//! The typed operator gives each hop a 16-bit state. A bound past that used to
//! wrap around, and a very large one was allocated for before anything ran.

// Rust guideline compliant

use std::time::Duration;

use anyhow::Result;
use uni_db::Uni;

use crate::child_run::{ChildEnd, is_child, run_in_child};

/// A chain of five vertices under a declared type `T`, and the same under the
/// undeclared `U`.
async fn chain() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property("k", uni_db::DataType::Int64)
        .edge_type("T", &["N"], &["N"])
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    for k in 0..5 {
        tx.execute(&format!("CREATE (:N {{k: {k}}})")).await?;
    }
    for t in ["T", "U"] {
        tx.execute(&format!(
            "MATCH (a:N), (b:N) WHERE b.k = a.k + 1 CREATE (a)-[:{t}]->(b)"
        ))
        .await?;
    }
    tx.commit().await?;
    Ok(db)
}

fn in_child(test: &str) {
    let name = format!("cypher_path::hop_bound_limits::{test}");
    let end = run_in_child(&name, Duration::from_secs(100), 16_384);
    assert!(matches!(end, ChildEnd::Passed), "{end:?}");
}

/// An upper bound no path reaches changes nothing, however large it is.
#[tokio::test]
async fn a_huge_upper_bound_answers_like_a_small_one() -> Result<()> {
    if !is_child() {
        in_child("a_huge_upper_bound_answers_like_a_small_one");
        return Ok(());
    }
    let db = chain().await?;
    let mut wrong = Vec::new();
    for t in ["T", "U"] {
        for bound in ["65533", "65534", "65535", "65536", "70000", "4000000000"] {
            for (query, want) in [
                ("MATCH (a:N {k: 0})-[r:@]->(b) RETURN b.k, size(r)", 4),
                ("MATCH (a:N {k: 0})-[:@]->(b) RETURN DISTINCT b.k", 4),
            ] {
                let query = query.replace('@', &format!("{t}*1..{bound}"));
                match db.session().query(&query).await {
                    Ok(rows) if rows.len() == want => {}
                    other => wrong.push(format!("{query}: {:?}", other.map(|r| r.len()))),
                }
            }
        }
    }
    let quantified = "MATCH ((a:N)-[:T]->(b:N)){1,70000} RETURN count(*)";
    let rows = db.session().query(quantified).await?;
    if rows.rows()[0].values()[0] != uni_db::Value::Int(10) {
        wrong.push(format!("{quantified}: {:?}", rows.rows()[0]));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A lower bound past the limit cannot be answered by the clamped search, so
/// it is refused rather than answered with nothing.
#[tokio::test]
async fn a_lower_bound_past_the_limit_is_refused() -> Result<()> {
    if !is_child() {
        in_child("a_lower_bound_past_the_limit_is_refused");
        return Ok(());
    }
    let db = chain().await?;
    let query = "MATCH (a:N {k: 0})-[:T*70000..80000]->(b) RETURN b.k";
    let got = db.session().query(query).await;
    let error = got.map(|r| r.len()).unwrap_err().to_string();
    assert!(error.contains("65534"), "{error}");
    Ok(())
}
