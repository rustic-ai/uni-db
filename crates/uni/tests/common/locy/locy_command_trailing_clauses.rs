// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `ABDUCE ... RETURN` and `EXPLAIN RULE ... RETURN` are refused end to end.
//!
//! Neither command's result has rows (ABDUCE returns candidate modifications,
//! EXPLAIN RULE a derivation tree), so a RETURN projection has nothing to act
//! on. The program fails to parse and nothing is evaluated.

use anyhow::Result;
use uni_db::{Uni, UniError};

const RULE: &str = "CREATE RULE reachable AS MATCH (a:N)-[:E]->(b:N) YIELD KEY a, KEY b\n";

async fn db() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:N {name: 'A'})-[:E]->(:N {name: 'B'})")
        .await?;
    tx.commit().await?;
    Ok(db)
}

fn assert_parse_refusal(err: UniError, needle: &str) {
    match &err {
        UniError::Parse { message, .. } => {
            assert!(message.contains(needle), "unexpected message: {message}")
        }
        other => panic!("expected a parse error, got {other:?}"),
    }
}

#[tokio::test]
async fn abduce_return_refused_end_to_end() -> Result<()> {
    let db = db().await?;
    let err = db
        .session()
        .locy(&format!(
            "{RULE}ABDUCE NOT reachable WHERE a.name = 'A' RETURN b"
        ))
        .await
        .expect_err("ABDUCE ... RETURN must be refused");
    assert_parse_refusal(err, "ABDUCE does not take a RETURN clause");
    Ok(())
}

#[tokio::test]
async fn explain_return_refused_end_to_end() -> Result<()> {
    let db = db().await?;
    let err = db
        .session()
        .locy(&format!(
            "{RULE}EXPLAIN RULE reachable WHERE a.name = 'A' RETURN b"
        ))
        .await
        .expect_err("EXPLAIN RULE ... RETURN must be refused");
    assert_parse_refusal(err, "EXPLAIN RULE does not take a RETURN clause");
    Ok(())
}
