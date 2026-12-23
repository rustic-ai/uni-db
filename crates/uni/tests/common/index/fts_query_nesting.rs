// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The nesting limit of a full-text query.

// Rust guideline compliant

use std::time::Duration;

use anyhow::Result;
use uni_db::{Uni, UniError, Value};

use crate::child_run::{ChildEnd, is_child, run_in_child};

/// A deeply nested query is refused; it does not abort the process.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deeply_nested_query_is_refused() -> Result<()> {
    if is_child() {
        let db = Uni::in_memory().build().await?;
        let tx = db.session().tx().await?;
        for q in [
            "CREATE LABEL Doc (text STRING)",
            "CREATE (:Doc {text: 'apple'})",
            "CREATE FULLTEXT INDEX t FOR (d:Doc) ON EACH [d.text]",
        ] {
            tx.execute(q).await?;
        }
        tx.commit().await?;
        let run = |q: String| {
            let session = db.session();
            async move {
                session
                    .query_with(
                        "CALL uni.fts.query('Doc', 'text', $q, 10) YIELD node RETURN count(*)",
                    )
                    .param("q", q)
                    .fetch_all()
                    .await
                    .map(|r| r.rows()[0].values().to_vec())
            }
        };
        let control = run("(apple)".to_string()).await?;
        assert_eq!(control, [Value::Int(1)], "control");
        let deep = run(format!(
            "{}apple{}",
            "(".repeat(100_000),
            ")".repeat(100_000)
        ))
        .await;
        match deep {
            Err(UniError::InvalidArgument { message, .. }) if message.contains("64") => {}
            other => panic!("want a typed refusal naming the limit, got {other:?}"),
        }
        return Ok(());
    }
    let end = run_in_child(
        "index::fts_query_nesting::deeply_nested_query_is_refused",
        Duration::from_secs(120),
        32_768,
    );
    assert!(matches!(end, ChildEnd::Passed), "{end:?}");
    Ok(())
}
