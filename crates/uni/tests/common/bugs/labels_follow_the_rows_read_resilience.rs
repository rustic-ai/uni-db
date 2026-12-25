// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The index of vertex labels holds those of the rows a handle reads.
//!
//! A traversal of an undeclared relationship type drops an end the index has no
//! labels for. So whatever makes rows visible (a bulk load, its completion in
//! the background, a restore) makes their labels visible with them, what an
//! open undoes is not in it, and a handle that reads only what changed ends up
//! with what a new one reads.

// Rust guideline compliant

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use anyhow::Result;
use uni_db::{Session, Uni, UniConfig, Value, Vid};

use crate::crash_harness;

const CHILD: &str = "bugs::labels_follow_the_rows_read_resilience::labels_abort_child";

/// How long a test waits for another task before it fails.
pub(super) const PATIENCE: Duration = Duration::from_secs(60);

pub(super) fn quiet() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: 1_000_000,
        read_cut_refresh: Some(Duration::ZERO),
        ..Default::default()
    }
}

pub(super) async fn open(path: &Path) -> Result<Uni> {
    let uri = path.to_str().unwrap();
    Ok(Uni::open(uri).config(quiet()).build().await?)
}

pub(super) async fn open_reader(path: &Path) -> Result<Uni> {
    let uri = path.to_str().unwrap();
    let builder = Uni::open(uri).config(quiet()).read_only();
    Ok(builder.build().await?)
}

pub(super) async fn count(session: &Session, pattern: &str) -> Result<i64> {
    let statement = format!("MATCH {pattern} RETURN count(r) AS c");
    Ok(session.query(&statement).await?.rows()[0].get::<i64>("c")?)
}

/// The vertices `pattern`, of a vertex `n`, finds.
pub(super) async fn vids(session: &Session, pattern: &str) -> Result<Vec<Vid>> {
    let statement = format!("MATCH {pattern} RETURN id(n) AS i ORDER BY i");
    let result = session.query(&statement).await?;
    result
        .rows()
        .iter()
        .map(|row| Ok(Vid::from(row.get::<i64>("i")? as u64)))
        .collect()
}

/// The labels `db` holds in memory for `vid`, sorted.
pub(super) fn labels(db: &Uni, vid: Vid) -> Option<Vec<String>> {
    let mut labels = db.storage().get_labels_from_index(vid)?;
    labels.sort();
    Some(labels)
}

pub(super) fn only(label: &str) -> Option<Vec<String>> {
    Some(vec![label.to_string()])
}

/// Stops whoever passes `seam` until the sender returned is dropped; the
/// receiver tells of each.
pub(super) fn stop_at(seam: &str) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (reached, seen) = mpsc::channel();
    let (go, wait) = mpsc::channel::<()>();
    let (reached, wait) = (Mutex::new(reached), Mutex::new(wait));
    fail::cfg_callback(seam.to_string(), move || {
        let _ = reached.lock().unwrap().send(());
        let _ = wait.lock().unwrap().recv_timeout(PATIENCE);
    })
    .unwrap();
    (seen, go)
}

/// Waits for `seen` without holding up the runtime.
pub(super) async fn reached(seen: mpsc::Receiver<()>) -> Result<()> {
    tokio::task::spawn_blocking(move || seen.recv_timeout(PATIENCE)).await??;
    Ok(())
}

/// Loads two vertices `P` in bulk; returns them and how the commit ended.
async fn load(db: &Uni, k: i64) -> Result<(Vec<Vid>, Result<()>)> {
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().build()?;
    let rows = [k, k + 1].map(|k| HashMap::from([("k".to_string(), Value::Int(k))]));
    let vids = bulk.insert_vertices("P", rows.to_vec()).await?;
    let outcome = bulk.commit().await;
    drop(tx);
    Ok((vids, outcome.map(|_| ())))
}

/// As soon as a load can be seen, so can the labels of its vertices, and a fork
/// created then has them, whether the commit published the load or a task that
/// completed it later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bulk_load_is_never_seen_without_its_labels() -> Result<()> {
    for completed_later in [false, true] {
        let at = format!("completed later: {completed_later}");
        let dir = tempfile::tempdir()?;
        let db = Arc::new(open(dir.path()).await?);
        db.session().run("CREATE LABEL P (k INT)").await?;
        db.session().run("CREATE (:P {k: 1})").await?;
        db.flush().await?;

        let (seen, go) = stop_at("bulk::after-show");
        let in_between = {
            let (db, at) = (Arc::clone(&db), at.clone());
            tokio::spawn(async move {
                reached(seen).await?;
                let session = db.session();
                let loaded = vids(&session, "(n:P) WHERE n.k >= 100").await?;
                assert_eq!(loaded.len(), 2, "{at}: premise: the load is visible");
                for vid in &loaded {
                    assert_eq!(labels(&db, *vid), only("P"), "{at}: {vid:?}");
                }
                // Also by a transaction, which `run` begins for this.
                let create = "MATCH (a:P {k: 100}), (b:P {k: 101}) \
                              CREATE (a)-[:NEXT]->(b) RETURN id(a) AS i";
                let created = session.run(create).await?.rows().len();
                assert_eq!(created, 1, "{at}: the rows the CREATE matched");
                let fork = session.fork("between").await?;
                for (session, whose) in [(&session, "primary"), (&fork, "fork")] {
                    for pattern in ["(:P)-[r:NEXT]->(:P)", "(:P)<-[r:NEXT]-(:P)"] {
                        let found = count(session, pattern).await?;
                        assert_eq!(found, 1, "{at}: {whose}: {pattern}");
                    }
                }
                drop(go);
                anyhow::Ok(())
            })
        };

        if completed_later {
            fail::cfg("bulk::commit::publish-table", "1*off->1*return->off").unwrap();
            fail::cfg("bulk::commit::complete-publish", "return").unwrap();
            fail::cfg("bulk::redrive::attempt", "return").unwrap();
        }
        let (loaded, outcome) = load(&db, 100).await?;
        if completed_later {
            assert!(outcome.is_err(), "premise: the commit does not finish");
            for vid in &loaded {
                assert_eq!(labels(&db, *vid), None, "{at}: not published yet");
            }
            for seam in [
                "bulk::commit::publish-table",
                "bulk::commit::complete-publish",
                "bulk::redrive::attempt",
            ] {
                fail::remove(seam);
            }
        } else {
            outcome?;
        }
        tokio::time::timeout(2 * PATIENCE, in_between).await???;
        fail::remove("bulk::after-show");

        // The fork opened again reads its own branch, load included.
        let fork = db.session().fork("between").await?;
        assert_eq!(count(&fork, "(:P)-[r:NEXT]->(:P)").await?, 1, "{at}: fork");
    }
    Ok(())
}

/// The step that shows a load is one for transactions too. One begun after it
/// finds the rows, their keys and their edges, and is free to delete what an
/// edge of the load joins; one begun before never does, and is refused where it
/// clashes with the load.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_sees_a_bulk_load_as_soon_as_a_statement_does() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Arc::new(open(dir.path()).await?);
    let session = db.session();
    session.run("CREATE LABEL P (k INT)").await?;
    session.run("CREATE EDGE TYPE E FROM P TO P").await?;
    session
        .run("CREATE CONSTRAINT p_k ON (p:P) ASSERT p.k IS UNIQUE")
        .await?;
    session.run("CREATE (:P {k: 1}), (:P {k: 2})").await?;
    db.flush().await?;
    let stored = vids(&session, "(n:P)").await?;

    let loading = db.session().tx().await?;
    let mut bulk = loading.bulk_writer().build()?;
    let row = HashMap::from([("k".to_string(), Value::Int(100))]);
    let loaded = bulk.insert_vertices("P", vec![row]).await?;
    let edge = uni_bulk::EdgeData::new(loaded[0], stored[0], HashMap::new());
    bulk.insert_edges("E", vec![edge]).await?;
    let before = db.session().tx().await?;

    let (seen, go) = stop_at("bulk::after-show");
    let in_between = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            reached(seen).await?;
            let session = db.session();
            let found = vids(&session, "(n:P {k: 100})").await?;
            assert_eq!(found, loaded, "premise: a statement finds the load");

            let ask = "MATCH (n:P {k: 100}) RETURN n.k AS k";
            let after = session.tx().await?;
            assert_eq!(after.query(ask).await?.rows().len(), 1, "begun after");
            after.rollback();
            assert_eq!(before.query(ask).await?.rows().len(), 0, "begun before");
            let clash = async {
                before.execute("CREATE (:P {k: 100})").await?;
                before.commit().await
            };
            assert!(clash.await.is_err(), "the key of a load it did not see");

            let second = session.run("CREATE (:P {k: 100})").await;
            assert!(second.is_err(), "the key is taken");
            session.run("MATCH (n:P {k: 1}) DETACH DELETE n").await?;
            assert_eq!(count(&session, "(:P)-[r:E]->(:P)").await?, 0);
            drop(go);
            anyhow::Ok(())
        })
    };
    bulk.commit().await?;
    drop(loading);
    tokio::time::timeout(2 * PATIENCE, in_between).await???;
    fail::remove("bulk::after-show");
    assert_eq!(vids(&session, "(n:P {k: 100})").await?.len(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bulk_load_that_fails_leaves_no_labels() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    db.session().run("CREATE LABEL P (k INT)").await?;
    fail::cfg("bulk::commit::before-commit-point", "return").unwrap();
    let (loaded, outcome) = load(&db, 100).await?;
    fail::remove("bulk::commit::before-commit-point");
    assert!(outcome.is_err(), "premise");
    for vid in loaded {
        assert_eq!(labels(&db, vid), None);
    }
    Ok(())
}

/// A load that a crash left unpublished is completed by the next open, which
/// read the labels before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bulk_load_completed_by_an_open_has_its_labels() -> Result<()> {
    for flushed_before in [false, true] {
        let dir = tempfile::tempdir()?;
        let db = open(dir.path()).await?;
        db.session().run("CREATE LABEL P (k INT)").await?;
        if flushed_before {
            db.session().run("CREATE (:P {k: 1})").await?;
            db.flush().await?;
        }
        fail::cfg("bulk::commit::publish-table", "1*off->1*return->off").unwrap();
        fail::cfg("bulk::commit::complete-publish", "return").unwrap();
        fail::cfg("bulk::redrive::attempt", "return").unwrap();
        let (loaded, outcome) = load(&db, 100).await?;
        assert!(outcome.is_err(), "premise: the load is not published");
        db.shutdown().await?;
        fail::remove("bulk::commit::publish-table");
        fail::remove("bulk::commit::complete-publish");
        fail::remove("bulk::redrive::attempt");

        let db = open(dir.path()).await?;
        for vid in loaded {
            assert_eq!(labels(&db, vid), only("P"), "flushed: {flushed_before}");
        }
        db.shutdown().await?;
    }
    Ok(())
}

/// The labels a restore brings back are there with the rows it brings back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_is_never_seen_without_its_labels() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Arc::new(open(dir.path()).await?);
    let session = db.session();
    session
        .run("CREATE (:Old {k: 1})-[:NEXT]->(:Gone {k: 2})")
        .await?;
    let old = vids(&session, "(n:Old)").await?[0];
    let gone = vids(&session, "(n:Gone)").await?[0];
    let snapshot = db.create_snapshot("before").await?;
    session.run("MATCH (n:Old) SET n:New REMOVE n:Old").await?;
    session.run("MATCH (n:Gone) DETACH DELETE n").await?;
    session.run("CREATE (:Late {k: 3})").await?;
    let late = vids(&session, "(n:Late)").await?[0];
    db.flush().await?;
    assert_eq!(labels(&db, old), only("New"), "premise");
    assert_eq!(labels(&db, gone), None, "premise");
    drop(session);

    let (seen, go) = stop_at("restore::after-publish");
    let in_between = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            reached(seen).await?;
            let session = db.session();
            assert_eq!(labels(&db, old), only("Old"));
            assert_eq!(labels(&db, gone), only("Gone"));
            assert_eq!(labels(&db, late), None);
            // The rows are read with their edges, once the restore is done.
            let read = tokio::spawn(async move { vids(&session, "(n:Old)").await });
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(!read.is_finished(), "it must wait for the restore");
            drop(go);
            assert_eq!(read.await??, [old], "the restored rows are read");
            anyhow::Ok(())
        })
    };
    db.restore_snapshot(&snapshot).await?;
    tokio::time::timeout(2 * PATIENCE, in_between).await???;
    fail::remove("restore::after-publish");
    assert_eq!(labels(&db, old), only("Old"));
    for pattern in ["(:Old)-[r:NEXT]->(:Gone)", "(:Gone)<-[r:NEXT]-(:Old)"] {
        assert_eq!(count(&db.session(), pattern).await?, 1, "{pattern}");
    }
    Ok(())
}

/// Child entry point of the crash test; does nothing when run directly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "crash-harness child; driven by its parent test"]
async fn labels_abort_child() -> Result<()> {
    let Some((scenario, path)) = crash_harness::child_env() else {
        return Ok(());
    };
    let db = open(&path).await?;
    let session = db.session();
    match scenario.as_str() {
        "first flush" => {}
        "later flush" => {
            session.run("CREATE (:Old {k: 1}), (:Gone {k: 2})").await?;
            db.flush().await?;
            session.run("MATCH (n:Old) SET n:New REMOVE n:Old").await?;
            session.run("MATCH (n:Gone) DELETE n").await?;
        }
        other => crash_harness::unknown_scenario(CHILD, other),
    }
    session.run("CREATE (:Late {k: 3})").await?;
    crash_harness::abort_at("flush::before-manifest");
    db.flush().await?;
    Ok(())
}

/// An open reads the labels before it undoes the rows that no manifest names.
/// The replay of the WAL covers what it had read wrongly until the next flush,
/// so this asks the index itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_open_has_no_labels_of_the_rows_it_undid() -> Result<()> {
    for scenario in ["first flush", "later flush"] {
        let dir = tempfile::tempdir()?;
        let path = dir.path();
        crash_harness::run_child_async(CHILD, scenario, path).await;

        if scenario == "later flush" {
            // It undoes nothing, and reads what the manifest names.
            let reader = open_reader(path).await?;
            let session = reader.session();
            let new = vids(&session, "(n:New)").await?[0];
            let late = vids(&session, "(n:Late)").await?[0];
            assert_eq!(labels(&reader, new), only("Old"), "reader");
            assert_eq!(labels(&reader, late), None, "reader");
            drop(session);
            reader.shutdown().await?;
        }

        let db = open(path).await?;
        let session = db.session();
        let late = vids(&session, "(n:Late)").await?[0];
        assert_eq!(labels(&db, late), None, "{scenario}");
        if scenario == "later flush" {
            let new = vids(&session, "(n:New)").await?[0];
            assert_eq!(labels(&db, new), only("Old"), "{scenario}");
        }
        db.flush().await?;
        assert_eq!(labels(&db, late), only("Late"), "{scenario}: flushed");
        if scenario == "later flush" {
            let new = vids(&session, "(n:New)").await?[0];
            assert_eq!(labels(&db, new), only("New"), "{scenario}: flushed");
        }
        drop(session);
        db.shutdown().await?;
    }
    Ok(())
}

/// Checks that `reader`, which follows the store, holds the labels that a
/// reader opened now reads, for each of `known`.
async fn check_follows(reader: &Uni, path: &Path, known: &BTreeSet<u64>, at: &str) -> Result<()> {
    reader.session().query("RETURN 1 AS one").await?;
    let fresh = open_reader(path).await?;
    for vid in known.iter().copied().map(Vid::from) {
        assert_eq!(labels(reader, vid), labels(&fresh, vid), "{at}: {vid:?}");
    }
    fresh.shutdown().await?;
    Ok(())
}

/// A reader reads the labels of what changed, all of them only where that is
/// not enough, and has the same ones as a reader opened at that point.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_that_follows_has_the_labels_of_a_new_one() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let db = open(path).await?;
    let session = db.session();
    let mut known = BTreeSet::new();
    session.run("CREATE LABEL P (k INT)").await?;
    session
        .run("UNWIND range(1, 6) AS k CREATE (:A {k: k})")
        .await?;
    db.flush().await?;
    let all = "(n)";
    known.extend(vids(&session, all).await?.iter().map(|vid| vid.as_u64()));

    let reader = open_reader(path).await?;
    check_follows(&reader, path, &known, "opened").await?;
    let passes = reader.storage().vid_labels_passes();
    for (at, statements) in [
        ("created", &["CREATE (:B {k: 7})-[:NEXT]->(:B {k: 8})"][..]),
        (
            "relabeled",
            &[
                "MATCH (n:A {k: 1}) SET n:C REMOVE n:A",
                "MATCH (n:B {k: 7}) SET n:D",
            ][..],
        ),
        (
            "deleted",
            &["MATCH (n) WHERE n.k IN [2, 7] DETACH DELETE n"][..],
        ),
        ("compacted", &["MATCH (n:A {k: 3}) SET n:E"][..]),
    ] {
        for statement in statements {
            session.run(*statement).await?;
        }
        db.flush().await?;
        if at == "compacted" {
            db.storage().compact().await?;
        }
        known.extend(vids(&session, all).await?.iter().map(|vid| vid.as_u64()));
        check_follows(&reader, path, &known, at).await?;
        assert_eq!(
            reader.storage().vid_labels_passes(),
            passes,
            "{at}: only what changed was read"
        );
    }

    // A load has its version from its start, below those of the flush between.
    let tx = db.session().tx().await?;
    let mut bulk = tx.bulk_writer().batch_size(1).build()?;
    let row = |k| vec![HashMap::from([("k".to_string(), Value::Int(k))])];
    let mut loaded = bulk.insert_vertices("P", row(100)).await?;
    session.run("CREATE (:B {k: 9})").await?;
    db.flush().await?;
    check_follows(&reader, path, &known, "beside a load").await?;
    loaded.extend(bulk.insert_vertices("P", row(101)).await?);
    bulk.commit().await?;
    drop(tx);
    known.extend(loaded.iter().map(|vid| vid.as_u64()));
    known.extend(vids(&session, all).await?.iter().map(|vid| vid.as_u64()));
    check_follows(&reader, path, &known, "loaded").await?;
    for vid in &loaded {
        assert_eq!(labels(&reader, *vid), only("P"));
    }

    let snapshot = db.create_snapshot("before").await?;
    session.run("MATCH (n:A) SET n:Z REMOVE n:A").await?;
    session.run("CREATE (:B {k: 10})").await?;
    db.flush().await?;
    known.extend(vids(&session, all).await?.iter().map(|vid| vid.as_u64()));
    check_follows(&reader, path, &known, "after a snapshot").await?;
    db.restore_snapshot(&snapshot).await?;
    check_follows(&reader, path, &known, "restored").await?;
    session.run("CREATE (:B {k: 11})").await?;
    db.flush().await?;
    known.extend(vids(&session, all).await?.iter().map(|vid| vid.as_u64()));
    check_follows(&reader, path, &known, "written since").await?;

    drop(session);
    reader.shutdown().await?;
    db.shutdown().await?;
    Ok(())
}

/// Two histories with a common beginning and as many rows are told apart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_does_not_take_a_restored_history_for_a_later_one() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let db = open(path).await?;
    let session = db.session();
    session.run("CREATE (:Shared {k: 1})").await?;
    let shared = db.create_snapshot("shared").await?;
    session.run("MATCH (n:Shared) SET n:One").await?;
    let one = db.create_snapshot("one").await?;
    db.restore_snapshot(&shared).await?;
    session.run("MATCH (n:Shared) SET n:Two").await?;
    db.flush().await?;

    let reader = open_reader(path).await?;
    let vid = vids(&reader.session(), "(n)").await?[0];
    let with = |other: &str| {
        let mut both = vec![other.to_string(), "Shared".to_string()];
        both.sort();
        Some(both)
    };
    assert_eq!(labels(&reader, vid), with("Two"), "premise");
    db.restore_snapshot(&one).await?;
    check_follows(&reader, path, &BTreeSet::from([vid.as_u64()]), "restored").await?;
    assert_eq!(labels(&reader, vid), with("One"));

    drop(session);
    reader.shutdown().await?;
    db.shutdown().await?;
    Ok(())
}

/// A fork that is opened again reads the labels of what it and its parent wrote
/// since the fork point, and all of them if a load of the parent, begun before
/// it, was shown after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopened_fork_has_the_labels_of_its_own_rows() -> Result<()> {
    for load_across in [false, true] {
        let at = format!("a load across the fork point: {load_across}");
        let dir = tempfile::tempdir()?;
        let db = open(dir.path()).await?;
        let session = db.session();
        session.run("CREATE LABEL P (k INT)").await?;
        session
            .run(
                "CREATE (a:A {k: 1})-[:NEXT]->(b:B {k: 2})-[:NEXT]->(c:C {k: 3})\
                 -[:NEXT]->(d:D {k: 4})",
            )
            .await?;
        db.flush().await?;
        let tx = db.session().tx().await?;
        let mut bulk = tx.bulk_writer().batch_size(1).build()?;
        let row = |k| vec![HashMap::from([("k".to_string(), Value::Int(k))])];
        if load_across {
            bulk.insert_vertices("P", row(100)).await?;
            // Puts the fork point above the version of the load.
            session.run("CREATE (:Z {k: 0})").await?;
        }

        let fork = session.fork("f").await?;
        fork.run("MATCH (n:B) SET n:OfFork REMOVE n:B").await?;
        fork.run("MATCH (n:D) CREATE (n)-[:NEXT]->(:E {k: 5})")
            .await?;
        fork.flush().await?;
        drop(fork);
        session
            .run("MATCH (n:C) SET n:OfPrimary REMOVE n:C")
            .await?;
        session.run("MATCH (n:A) DETACH DELETE n").await?;
        session.run("CREATE (:F {k: 5}), (:F {k: 6})").await?;
        db.flush().await?;
        if load_across {
            bulk.commit().await?;
        } else {
            bulk.abort().await?;
        }
        drop(tx);

        drop(session);
        db.shutdown().await?;

        let db = open(dir.path()).await?;
        let session = db.session();
        let passes = db.storage().vid_labels_passes();
        let fork = session.fork("f").await?;
        for pattern in [
            "(:A)-[r:NEXT]->(:OfFork)",
            "(:OfFork)-[r:NEXT]->(:C)",
            "(:C)-[r:NEXT]->(:D)",
            "(:D)-[r:NEXT]->(:E)",
            "(:E)<-[r:NEXT]-(:D)",
            "(:OfFork)<-[r:NEXT]-(:A)",
        ] {
            assert_eq!(count(&fork, pattern).await?, 1, "{at}: {pattern}");
        }
        for pattern in [
            "()-[r:NEXT]->(:B)",
            "()-[r:NEXT]->(:F)",
            "()-[r:NEXT]->(:P)",
            "()-[r:NEXT]-(:OfPrimary)",
        ] {
            assert_eq!(count(&fork, pattern).await?, 0, "{at}: {pattern}");
        }
        assert_eq!(
            db.storage().vid_labels_passes() - passes,
            u64::from(load_across),
            "{at}: reads all labels only if it must"
        );
        drop(fork);
        drop(session);
        db.shutdown().await?;
    }
    Ok(())
}
