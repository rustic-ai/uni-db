// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Session epochs are reused once their session has ended.

// Rust guideline compliant

use std::time::Duration;

use anyhow::Result;
use uni_db::{Uni, Value};

use crate::child_run::{ChildEnd, is_child, run_in_child};

/// The single value `cypher` returns.
async fn flag(db: &Uni, cypher: &str) -> Result<Value> {
    Ok(db.session().query(cypher).await?.rows()[0].values()[0].clone())
}

/// Graph-compute calls keep working however many ran before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn calls_keep_working_after_65535_sessions() -> Result<()> {
    if is_child() {
        let db = Uni::in_memory().build().await?;
        db.schema()
            .label("N")
            .edge_type("E", &["N"], &["N"])
            .apply()
            .await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:N)-[:E]->(:N)").await?;
        tx.commit().await?;
        let call = "MATCH (n:N) WITH n LIMIT 1 CALL uni.algo.gcpagerank(id(n), 0.85) YIELD score RETURN count(score) > 0";
        assert_eq!(flag(&db, call).await?, Value::Bool(true), "first call");
        // Each call takes one epoch of this process.
        for i in 0..65_600 {
            if let Err(e) = uni_plugin_builtin::algorithms::graph_compute::next_session_epoch() {
                eprintln!("epoch request {i} failed: {e}");
                break;
            }
        }
        assert_eq!(
            flag(&db, call).await?,
            Value::Bool(true),
            "after 65,535 sessions"
        );
        return Ok(());
    }
    let end = run_in_child(
        "graph_algo::graph_compute_epochs::calls_keep_working_after_65535_sessions",
        Duration::from_secs(120),
        32_768,
    );
    assert!(matches!(end, ChildEnd::Passed), "{end:?}");
    Ok(())
}
