// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Every duration of the configuration, at zero and at the largest value.
//!
//! The interval of a background task cannot be either: a timer refuses zero
//! and has no instant that far away. The task ended with a panic that nobody
//! saw, and the database went on without time-based flushes, fork expiry or
//! compaction. Such a value is refused, by the name of its option.
//!
//! Any other duration may be refused or honoured, but nothing panics over it.

// Rust guideline compliant

use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::Result;
use futures::FutureExt;
use uni_common::config::{
    CompactionConfig, IndexRebuildConfig, ObjectStoreConfig, PluginLimits, WriteThrottleConfig,
    WriterLeaseConfig,
};
use uni_db::{Uni, UniConfig, UniError};

use crate::child_run::{ChildEnd, is_child, run_in_child};

type Set = fn(&mut UniConfig, Duration);

/// How often a background task runs.
const INTERVALS: &[(&str, Set)] = &[
    ("auto_flush_interval", |c, d| {
        c.auto_flush_interval = Some(d)
    }),
    ("compaction.check_interval", |c, d| {
        c.compaction.check_interval = d;
    }),
    ("index_rebuild.worker_check_interval", |c, d| {
        c.index_rebuild.auto_rebuild_enabled = true;
        c.index_rebuild.worker_check_interval = d;
    }),
    ("fork_sweeper_interval", |c, d| c.fork_sweeper_interval = d),
    ("fork_index_builder_interval", |c, d| {
        c.fork_index_builder_interval = d;
    }),
];

/// Every other duration.
const OTHERS: &[(&str, Set)] = &[
    ("compaction.max_l1_age", |c, d| c.compaction.max_l1_age = d),
    ("compaction.version_retention", |c, d| {
        c.compaction.version_retention = d;
    }),
    ("throttle.base_delay", |c, d| c.throttle.base_delay = d),
    ("query_timeout", |c, d| c.query_timeout = d),
    ("commit_timeout", |c, d| c.commit_timeout = d),
    ("object_store.connect_timeout", |c, d| {
        c.object_store.connect_timeout = d;
    }),
    ("object_store.read_timeout", |c, d| {
        c.object_store.read_timeout = d;
    }),
    ("object_store.write_timeout", |c, d| {
        c.object_store.write_timeout = d;
    }),
    ("object_store.retry_backoff_base", |c, d| {
        c.object_store.retry_backoff_base = d;
    }),
    ("object_store.retry_backoff_max", |c, d| {
        c.object_store.retry_backoff_max = d;
    }),
    ("writer_lease.ttl", |c, d| c.writer_lease.ttl = d),
    ("writer_lease.renew_interval", |c, d| {
        c.writer_lease.renew_interval = d;
    }),
    ("writer_lease.acquire_grace", |c, d| {
        c.writer_lease.acquire_grace = d;
    }),
    ("writer_lease.clock_skew", |c, d| {
        c.writer_lease.clock_skew = d;
    }),
    ("read_cut_refresh", |c, d| c.read_cut_refresh = Some(d)),
    ("index_rebuild.retry_delay", |c, d| {
        c.index_rebuild.auto_rebuild_enabled = true;
        c.index_rebuild.retry_delay = d;
    }),
    ("index_rebuild.max_index_age", |c, d| {
        c.index_rebuild.auto_rebuild_enabled = true;
        c.index_rebuild.max_index_age = Some(d);
    }),
    ("flush_stream_timeout", |c, d| c.flush_stream_timeout = d),
    ("drop_fork_drain_timeout", |c, d| {
        c.drop_fork_drain_timeout = d;
    }),
    ("flush_drain_timeout", |c, d| c.flush_drain_timeout = d),
    ("fork_default_ttl", |c, d| c.fork_default_ttl = Some(d)),
    ("ec_flush_interval", |c, d| c.ec_flush_interval = d),
    ("plugin_limits.call_timeout", |c, d| {
        c.plugin_limits.call_timeout = Some(d);
    }),
];

/// Names every field of the configuration, so that a new one does not compile
/// until it is named here. A new duration also goes into a table above.
#[expect(deprecated, reason = "an exhaustive pattern names these fields too")]
fn every_field(config: UniConfig) {
    let UniConfig {
        cache_size: _,
        parallelism: _,
        batch_size: _,
        execution_batch_size: _,
        max_frontier_size: _,
        auto_flush_threshold: _,
        commit_channel_capacity: _,
        auto_flush_interval: _,
        auto_flush_min_mutations: _,
        wal_enabled: _,
        compaction,
        throttle,
        file_sandbox: _,
        query_timeout: _,
        commit_timeout: _,
        max_query_memory: _,
        regex_backtrack_limit: _,
        max_transaction_memory: _,
        max_compaction_rows: _,
        max_recursive_cte_iterations: _,
        vector_knn_default_k: _,
        lance_metadata_cache_bytes: _,
        lance_index_cache_bytes: _,
        object_store,
        writer_lease,
        read_cut_refresh: _,
        index_rebuild,
        strict_schema: _,
        partial_lance_writes: _,
        defer_embeddings: _,
        fork_fragment_warn_threshold: _,
        tx_id_reservoir_batch: _,
        async_flush_enabled: _,
        max_pending_flushes: _,
        flush_stream_timeout: _,
        drop_fork_drain_timeout: _,
        flush_drain_timeout: _,
        max_forks: _,
        fork_default_ttl: _,
        fork_sweeper_interval: _,
        disable_fork_sweeper: _,
        fork_index_build_threshold: _,
        fork_index_builder_interval: _,
        disable_fork_index_builder: _,
        ssi_enabled: _,
        ec_flush_interval: _,
        ec_flush_threshold: _,
        crdt_decode_mode: _,
        plugin_limits,
        // The same limits as `plugin_limits`, for one runtime.
        plugin_runtime_limits: _,
    } = config;
    let CompactionConfig {
        enabled: _,
        max_l1_runs: _,
        max_l1_size_bytes: _,
        max_l1_age: _,
        check_interval: _,
        worker_threads: _,
        frozen_segments_compact_threshold: _,
        version_retention: _,
    } = compaction;
    let WriteThrottleConfig {
        soft_limit: _,
        hard_limit: _,
        base_delay: _,
    } = throttle;
    let ObjectStoreConfig {
        connect_timeout: _,
        read_timeout: _,
        write_timeout: _,
        max_retries: _,
        retry_backoff_base: _,
        retry_backoff_max: _,
    } = object_store;
    let WriterLeaseConfig {
        ttl: _,
        renew_interval: _,
        acquire_grace: _,
        clock_skew: _,
    } = writer_lease;
    let IndexRebuildConfig {
        max_retries: _,
        retry_delay: _,
        worker_check_interval: _,
        growth_trigger_ratio: _,
        max_index_age: _,
        auto_rebuild_enabled: _,
    } = index_rebuild;
    let PluginLimits {
        call_timeout: _,
        fuel_per_call: _,
        max_memory_bytes: _,
        max_output_bytes: _,
        max_call_depth: _,
        max_concurrent_calls: _,
    } = plugin_limits;
}

/// Opens a database, writes, flushes and shuts it down; `Err` when the open
/// was refused. The shutdown waits for the background tasks, so a panic of one
/// has been seen when this returns.
async fn use_database(config: UniConfig) -> std::result::Result<(), UniError> {
    let db = Uni::in_memory().config(config).build().await?;
    // A limit may refuse the work. That is an answer; only a panic is not.
    let _ = db.session().run("CREATE (:N {i: 1})").await;
    let _ = db.flush().await;
    let _ = db.session().query("MATCH (n) RETURN n.i AS i").await;
    let _ = db.shutdown().await;
    Ok(())
}

/// Panics of every thread, in the child process alone.
fn record_panics() -> Arc<Mutex<Vec<String>>> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&seen);
    std::panic::set_hook(Box::new(move |info| {
        sink.lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(info.to_string());
    }));
    seen
}

/// What is wrong with the values zero and `Duration::MAX` of `options`.
async fn faults(options: &[(&str, Set)], must_refuse: bool) -> Vec<String> {
    let panics = record_panics();
    let mut wrong = Vec::new();
    for (name, set) in options {
        for value in [Duration::ZERO, Duration::MAX] {
            let mut config = UniConfig::default();
            set(&mut config, value);
            let run = AssertUnwindSafe(use_database(config)).catch_unwind();
            let end = tokio::time::timeout(Duration::from_secs(30), run).await;
            let panicked = std::mem::take(
                &mut *panics
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
            if !panicked.is_empty() {
                wrong.push(format!("{name} = {value:?}: {}", panicked.join("; ")));
                continue;
            }
            match end {
                Err(_) => wrong.push(format!("{name} = {value:?}: hangs")),
                Ok(Ok(Err(UniError::InvalidArgument { arg, .. }))) if arg == *name => {}
                Ok(Ok(Ok(()))) if must_refuse => {
                    wrong.push(format!("{name} = {value:?}: accepted"));
                }
                Ok(Ok(Err(err))) if must_refuse => {
                    wrong.push(format!("{name} = {value:?}: {err:?}"));
                }
                Ok(_) => {}
            }
        }
    }
    drop(std::panic::take_hook());
    wrong
}

fn in_child(test: &str) {
    let name = format!("accepted_inputs::config_durations::{test}");
    match run_in_child(&name, Duration::from_secs(150), 16_000) {
        ChildEnd::Passed => {}
        other => panic!("{test}: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_impossible_interval_of_a_background_task_is_refused() -> Result<()> {
    if !is_child() {
        in_child("an_impossible_interval_of_a_background_task_is_refused");
        return Ok(());
    }
    every_field(UniConfig::default());
    let wrong = faults(INTERVALS, true).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_other_duration_makes_anything_panic() -> Result<()> {
    if !is_child() {
        in_child("no_other_duration_makes_anything_panic");
        return Ok(());
    }
    let wrong = faults(OTHERS, false).await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The smallest and largest ordinary intervals still open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_possible_interval_is_accepted() -> Result<()> {
    const YEAR: Duration = Duration::from_secs(365 * 24 * 3600);
    for value in [Duration::from_millis(1), YEAR] {
        let mut config = UniConfig::default();
        for (_, set) in INTERVALS {
            set(&mut config, value);
        }
        use_database(config).await?;
    }
    Ok(())
}
