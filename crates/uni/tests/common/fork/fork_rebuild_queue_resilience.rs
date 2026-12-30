// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A fork's index rebuilds in the background leave primary's alone.
//!
//! The queue of rebuilds was one file for primary and every fork. A fork took
//! over the rebuilds primary had queued, ran them over its own rows, and put
//! its own list in place of primary's.
//!
//! The order of the rebuilds is set with the failpoints of the rebuild worker.
//! The registry of failpoints is global, so each test needs a process of its
//! own, as nextest gives it.

// Rust guideline compliant

use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use uni_db::UniConfig;

use super::fork_shared_indexes::{config, create, declare, load, open, wrong};

/// Every write of the list of rebuilds.
const SAVE: &str = "index_rebuild::save-state";
/// The start of a rebuild.
const EXECUTE: &str = "index_rebuild::execute";

/// How long an event may take before the test gives up on it.
const HANG: Duration = Duration::from_secs(60);

fn rebuilding() -> UniConfig {
    let mut config = config();
    config.index_rebuild.worker_check_interval = Duration::from_millis(10);
    config
}

/// Waits for the failpoint behind `events` to be reached `times` times.
async fn reached(events: &mut UnboundedReceiver<()>, times: usize, what: &str) -> Result<()> {
    for _ in 0..times {
        tokio::time::timeout(HANG, events.recv())
            .await
            .with_context(|| format!("not reached: {what}"))?
            .with_context(|| format!("removed: {what}"))?;
    }
    Ok(())
}

/// The labels in primary's list of rebuilds, in order.
fn queued(path: &Path) -> Result<Vec<String>> {
    let list = std::fs::read(path.join("storage/index_rebuild_state.json"))?;
    let list: serde_json::Value = serde_json::from_slice(&list)?;
    let tasks = list["tasks"].as_array().context("no tasks")?;
    let mut labels = Vec::new();
    for task in tasks {
        labels.push(task["label"].as_str().context("no label")?.to_owned());
    }
    labels.sort();
    Ok(labels)
}

/// A fork's load whose indexes are built in the background, once they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primary_finds_its_own_after_a_deferred_load_on_a_fork() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path(), rebuilding()).await?;
    declare(&db, "P").await?;
    create(&db.session(), "P", &[1, 2, 3], 1.0).await?;
    db.flush().await?;
    let fork = db.session().fork("f").await?;
    create(&db.session(), "P", &[4, 5], 1.0).await?;
    db.flush().await?;

    let (saved, mut saves) = unbounded_channel();
    fail::cfg_callback(SAVE, move || {
        // The receiver is gone once the test has seen what it waits for.
        let _ = saved.send(());
    })
    .expect("configure the failpoint");
    load(&fork, "P", &[11, 12, 13, 14, 15], 9.0, true).await?;
    // The list is written when the rebuild is queued, when it is begun and
    // when it is done.
    reached(&mut saves, 3, "the end of the fork's rebuild").await?;

    let primary = [1, 2, 3, 4, 5];
    let mut wrongs = wrong(&db.session(), "primary", "P", &primary, &primary).await?;
    let on_fork = [1, 2, 3, 11, 12, 13, 14, 15];
    wrongs.extend(wrong(&fork, "fork", "P", &on_fork, &on_fork).await?);
    drop(fork);
    db.shutdown().await?;
    let db = open(dir.path(), rebuilding()).await?;
    wrongs.extend(wrong(&db.session(), "reopened", "P", &primary, &primary).await?);
    assert!(wrongs.is_empty(), "{}", wrongs.join("\n"));
    db.shutdown().await?;
    fail::remove(SAVE);
    Ok(())
}

/// Holds every rebuild until it is opened.
#[derive(Debug, Default)]
struct Gate {
    open: Mutex<bool>,
    opened: Condvar,
}

impl Gate {
    fn pass(&self) {
        let open = self.open.lock().expect("gate");
        drop(self.opened.wait_while(open, |open| !*open).expect("gate"));
    }

    fn open(&self) {
        *self.open.lock().expect("gate") = true;
        self.opened.notify_all();
    }
}

/// Opens the gate when a test ends early, so that a held rebuild does not hold
/// the runtime.
struct OpenAtEnd(Arc<Gate>);

impl Drop for OpenAtEnd {
    fn drop(&mut self) {
        self.0.open();
    }
}

/// Primary has begun a rebuild of `A` when a fork queues one of `B`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fork_leaves_the_rebuilds_primary_queued_alone() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path(), rebuilding()).await?;
    declare(&db, "A").await?;
    declare(&db, "B").await?;
    create(&db.session(), "A", &[1, 2], 1.0).await?;
    create(&db.session(), "B", &[1, 2], 1.0).await?;
    db.flush().await?;
    let fork = db.session().fork("f").await?;

    let gate = Arc::new(Gate::default());
    let (begun, mut begins) = unbounded_channel();
    {
        let gate = Arc::clone(&gate);
        fail::cfg_callback(EXECUTE, move || {
            let _ = begun.send(());
            gate.pass();
        })
        .expect("configure the failpoint");
    }
    let end = OpenAtEnd(Arc::clone(&gate));
    load(&db.session(), "A", &[3, 4, 5], 1.0, true).await?;
    // Primary has written its list for the last time until the gate opens.
    reached(&mut begins, 1, "the start of primary's rebuild").await?;
    assert_eq!(queued(dir.path())?, ["A"], "premise");

    load(&fork, "B", &[3, 4], 1.0, true).await?;
    assert_eq!(
        queued(dir.path())?,
        ["A"],
        "primary's list, after the fork queued a rebuild of its own"
    );

    drop(end);
    drop(fork);
    db.shutdown().await?;
    fail::remove(EXECUTE);
    let db = open(dir.path(), rebuilding()).await?;
    let (a, b) = ([1, 2, 3, 4, 5], [1, 2]);
    let mut wrongs = wrong(&db.session(), "primary", "A", &a, &a).await?;
    wrongs.extend(wrong(&db.session(), "primary", "B", &b, &b).await?);
    let fork = db.session().fork("f").await?;
    let (a, b) = ([1, 2], [1, 2, 3, 4]);
    wrongs.extend(wrong(&fork, "fork", "A", &a, &a).await?);
    wrongs.extend(wrong(&fork, "fork", "B", &b, &b).await?);
    assert!(wrongs.is_empty(), "{}", wrongs.join("\n"));
    drop(fork);
    db.shutdown().await?;
    Ok(())
}
