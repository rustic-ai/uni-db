// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Planning is under the statement's deadline and its cancellation token.

// Rust guideline compliant

use std::time::{Duration, Instant};

use anyhow::Result;
use uni_db::{Uni, UniError};

/// Long enough to plan for far longer than the timeouts below.
fn slow_to_plan() -> String {
    format!("RETURN {} AS n", vec!["1"; 1500].join(" + "))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_that_is_slow_to_plan_stops_at_its_timeout() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let start = Instant::now();
    let answer = tokio::time::timeout(
        Duration::from_secs(60),
        db.session()
            .query_with(&slow_to_plan())
            .timeout(Duration::from_secs(1))
            .fetch_all(),
    )
    .await;
    let took = start.elapsed();
    assert!(took < Duration::from_secs(15), "planning ran {took:?}");
    match answer.expect("finished") {
        // Fast enough to plan now is as good as stopped.
        Ok(_) => {}
        Err(e) => assert!(matches!(e, UniError::Timeout { .. }), "{e}"),
    }
    Ok(())
}

/// A program that never gets back to its own check of the time is stopped
/// some seconds later all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_program_that_is_slow_to_plan_stops_soon_after_its_timeout() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let sum = vec!["n.x"; 1500].join(" + ");
    let program = format!(
        "CREATE RULE big AS MATCH (n:N) WHERE {sum} > 0 YIELD KEY n \
         QUERY big RETURN n"
    );
    let start = Instant::now();
    let answer = tokio::time::timeout(
        Duration::from_secs(60),
        db.session()
            .locy_with(&program)
            .timeout(Duration::from_secs(1))
            .run(),
    )
    .await;
    let took = start.elapsed();
    assert!(took < Duration::from_secs(20), "planning ran {took:?}");
    match answer.expect("finished") {
        Ok(_) => {}
        Err(e) => assert!(
            matches!(
                e,
                UniError::Timeout { .. } | UniError::LocyIncomplete { .. }
            ),
            "{e}"
        ),
    }
    Ok(())
}

/// Every long shape stops, whether it is planned, explained or both.
///
/// Each of these held a thread for much longer than its timeout: AND and OR
/// were typed again at each level, and the text of a deep plan was written
/// without a look at the clock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_long_statement_and_its_explain_stop_at_the_timeout() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let sum = slow_to_plan();
    let and = format!("RETURN {} AS n", vec!["1 < 2"; 1500].join(" AND "));
    let or = format!("RETURN {} AS n", vec!["1 > 2"; 1500].join(" OR "));
    let stages = format!("WITH 1 AS x {} RETURN x", "WITH x + 1 AS x ".repeat(400));
    for statement in [&sum, &and, &or, &stages] {
        for text in [statement.clone(), format!("EXPLAIN {statement}")] {
            let shape: String = text.chars().take(24).collect();
            let start = Instant::now();
            let answer = tokio::time::timeout(
                Duration::from_secs(60),
                db.session()
                    .query_with(&text)
                    .timeout(Duration::from_secs(1))
                    .fetch_all(),
            )
            .await;
            let took = start.elapsed();
            assert!(took < Duration::from_secs(15), "{shape}: ran {took:?}");
            match answer.expect("finished") {
                Ok(_) => {}
                Err(e) => assert!(matches!(e, UniError::Timeout { .. }), "{shape}: {e}"),
            }
        }
    }
    Ok(())
}
