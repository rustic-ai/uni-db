// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A flush that reaches `compaction.max_l1_runs` starts a compaction pass at
//! once, instead of at the background task's next `check_interval` tick.
//!
//! Every flush that writes adds one flush generation (`l1_runs`); the write
//! throttle delays writes from `throttle.soft_limit` generations on and stops
//! them at `throttle.hard_limit`, until a compaction pass folds the
//! generations. The pass that does so was started only by the background
//! task's timer (`check_interval`, 10 s by default), whatever `max_l1_runs`
//! said. Under frequent flushes (a 10 ms `auto_flush_interval`) the count
//! crossed both throttle limits in a fraction of a second and every write then
//! waited for the next tick: statements stalled for seconds in batches.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(compaction_wakes_on_run_count)'

// Rust guideline compliant

use std::time::Duration;

use uni_common::config::WriteThrottleConfig;
use uni_db::{DataType, Uni, UniConfig};

/// Compaction triggers at 4 runs; the throttle stops writes at 8. The timer
/// never ticks within the test, so only a flush can start the pass.
fn config() -> UniConfig {
    let mut config = UniConfig::default();
    config.auto_flush_interval = None;
    config.auto_flush_threshold = usize::MAX;
    config.compaction.enabled = true;
    config.compaction.max_l1_runs = 4;
    config.compaction.check_interval = Duration::from_secs(3600);
    config.throttle = WriteThrottleConfig {
        soft_limit: 6,
        hard_limit: 8,
        base_delay: Duration::from_millis(1),
    };
    config.query_timeout = Duration::from_secs(20);
    config
}

/// Twelve write-and-flush rounds, more than the hard limit, all complete: each
/// flush that reaches four runs starts a pass that folds them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compaction_wakes_on_run_count_before_the_throttle_stops_writes() {
    let dir = tempfile::tempdir().unwrap();
    let db = Uni::open(dir.path().to_str().unwrap())
        .config(config())
        .build()
        .await
        .unwrap();
    db.schema()
        .label("Item")
        .property("n", DataType::Int64)
        .apply()
        .await
        .unwrap();
    let rounds = async {
        for i in 0..12 {
            let tx = db.session().tx().await?;
            tx.execute(&format!("CREATE (:Item {{n: {i}}})")).await?;
            tx.commit().await?;
            db.flush().await?;
        }
        Ok::<_, uni_db::UniError>(())
    };
    let done = tokio::time::timeout(Duration::from_secs(60), rounds).await;
    assert!(
        matches!(done, Ok(Ok(()))),
        "writes stopped at the throttle's hard limit with {} flush generations: \
         no compaction pass ran although max_l1_runs is 4 ({done:?})",
        db.metrics().l1_run_count
    );
    let count = db
        .session()
        .query("MATCH (n:Item) RETURN count(n) AS c")
        .await
        .unwrap();
    assert_eq!(count.rows()[0].get::<i64>("c").unwrap(), 12);
}
