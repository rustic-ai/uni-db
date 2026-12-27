// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `uni.system.statistics_refresh` refreshes what the planner reads.
//!
//! The planner's statistics are the flushed row counts in the storage
//! manager's cardinality cache (EXPLAIN's estimates, the scan sizing). Every
//! flush invalidates the whole cache and a count is taken again only when a
//! scan needs it. The built-in job ran every 300 s, did nothing, and
//! reported `Done`. It now counts every declared label and edge type the
//! cache lacks.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(statistics_refresh_job)'

// Rust guideline compliant

use anyhow::{Context, Result};
use tokio_util::sync::CancellationToken;
use uni_db::scheduler::SchedulerJobHost;
use uni_db::{DataType, Uni};
use uni_plugin::QName;
use uni_plugin::traits::background::{JobContext, JobOutcome};
use uni_store::storage::cardinality::CardinalityKey;

/// The job's `execute` blocks on storage through `block_in_place`, as the
/// scheduler driver runs it, so the multi-thread runtime is required.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn statistics_refresh_job_counts_declared_labels_and_edge_types() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Person")
        .property("name", DataType::String)
        .label("Empty")
        .property("name", DataType::String)
        .edge_type("KNOWS", &["Person"], &["Person"])
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (a:Person {name: 'a'}), (b:Person {name: 'b'}), (c:Person {name: 'c'}), \
         (a)-[:KNOWS]->(b), (b)-[:KNOWS]->(c)",
    )
    .await?;
    tx.commit().await?;
    db.flush().await?;

    let storage = db.storage();
    let cache = storage.cardinality();
    let person = CardinalityKey::Vertex("Person".to_owned());
    let empty = CardinalityKey::Vertex("Empty".to_owned());
    let knows = CardinalityKey::EdgeType("KNOWS".to_owned());
    // The flush invalidated every count.
    for key in [&person, &empty, &knows] {
        assert_eq!(
            cache.get(key),
            None,
            "premise: {key:?} uncounted after the flush"
        );
    }

    let jobs = db.plugin_registry().background_jobs();
    let job = jobs
        .iter()
        .find(|j| j.definition().id == QName::new("uni", "system.statistics_refresh"))
        .context("the built-in job is registered")?;
    let host = SchedulerJobHost::new(db.storage());
    let outcome = job.execute(JobContext::new(CancellationToken::new(), None).with_host(&host))?;
    assert!(matches!(outcome, JobOutcome::Done), "{outcome:?}");

    assert_eq!(cache.get(&person), Some(3), "Person counted");
    assert_eq!(
        cache.get(&empty),
        Some(0),
        "a declared label with no rows counts zero"
    );
    assert_eq!(cache.get(&knows), Some(2), "KNOWS counted");
    Ok(())
}
