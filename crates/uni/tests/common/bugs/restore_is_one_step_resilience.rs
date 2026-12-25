// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A snapshot restore is one step for whatever runs beside it.
//!
//! It replaces the tables, the labels, the edges, the caches and the catalog one
//! after another. A statement that begins meanwhile waits for all of them; what
//! began before ends with `StoreRestored`, for the state it was reading is gone.
//! Schema changes and forks wait, a bulk load and a restore exclude each other,
//! and a restore that fails half way leaves nothing to read until a reopen. One
//! whose caller leaves goes on to its end.
//!
//! fail-rs's registry is process-global; nextest runs each test in its own
//! process.

// Rust guideline compliant

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use uni_db::{DataType, Session, Uni, UniConfig, UniError, Value, Vid};

use super::labels_follow_the_rows_read_resilience::{
    PATIENCE, count, labels, open, open_reader, quiet, reached, stop_at, vids,
};

/// While a restore is at either, some of the state is replaced and some not.
const SEAMS: [&str; 2] = ["restore::after-table", "restore::after-publish"];

/// How long a task that must wait is watched not to finish.
const WATCHED: Duration = Duration::from_millis(500);

/// Every relationship `NEXT`, as (label, value of `k`) of both ends.
type Edges = Vec<(String, i64, String, i64)>;

fn edge(from: (&str, i64), to: (&str, i64)) -> Edges {
    vec![(from.0.to_string(), from.1, to.0.to_string(), to.1)]
}

fn restored() -> Edges {
    edge(("Old", 1), ("Gone", 2))
}

fn replaced() -> Edges {
    edge(("New", 10), ("Late", 3))
}

/// Reads rows, labels and relationships in one statement.
async fn edges(session: &Session) -> Result<Edges> {
    let statement = "MATCH (a)-[:NEXT]->(b) \
                     RETURN labels(a)[0] AS a, a.k AS ak, labels(b)[0] AS b, b.k AS bk";
    let result = session.query(statement).await?;
    result
        .rows()
        .iter()
        .map(|row| {
            Ok((
                row.get::<String>("a")?,
                row.get::<i64>("ak")?,
                row.get::<String>("b")?,
                row.get::<i64>("bk")?,
            ))
        })
        .collect()
}

/// Gives `db` a snapshot of [`restored`] and then the state [`replaced`], with
/// its relationships read once; returns the snapshot.
async fn diverge(db: &Uni) -> Result<String> {
    let session = db.session();
    session.run("CREATE LABEL P (k INT)").await?;
    session
        .run("CREATE (:Old {k: 1})-[:NEXT]->(:Gone {k: 2})")
        .await?;
    let snapshot = db.create_snapshot("before").await?;
    assert_eq!(edges(&session).await?, restored(), "premise");
    session
        .run("MATCH (n:Old) SET n:New REMOVE n:Old SET n.k = 10")
        .await?;
    session.run("MATCH (n:Gone) DETACH DELETE n").await?;
    session
        .run("MATCH (n:New) CREATE (n)-[:NEXT]->(:Late {k: 3})")
        .await?;
    db.flush().await?;
    assert_eq!(edges(&session).await?, replaced(), "premise");
    Ok(snapshot)
}

/// Opens a store whose transactions keep no snapshot, so that they do not keep
/// a restore out.
async fn open_without_ssi(path: &Path) -> Result<Uni> {
    let config = UniConfig {
        ssi_enabled: false,
        ..quiet()
    };
    let uri = path.to_str().unwrap();
    Ok(Uni::open(uri).config(config).build().await?)
}

fn restoring(db: &Arc<Uni>, snapshot: &str) -> JoinHandle<Result<(), UniError>> {
    let (db, snapshot) = (Arc::clone(db), snapshot.to_string());
    tokio::spawn(async move { db.restore_snapshot(&snapshot).await })
}

/// Asserts that `work` ended because a snapshot was restored.
fn assert_overtaken<T: std::fmt::Debug>(work: Result<T, UniError>, at: &str) {
    assert!(
        matches!(work, Err(UniError::StoreRestored)),
        "{at}: {work:?}"
    );
}

fn two_rows() -> Vec<HashMap<String, Value>> {
    let row = |k| HashMap::from([("k".to_string(), Value::Int(k))]);
    vec![row(100), row(101)]
}

/// Whatever begins while the state is replaced waits, and then reads or changes
/// the restored state.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn what_begins_during_a_restore_waits_and_reads_the_restored_state() -> Result<()> {
    for seam in SEAMS {
        let dir = tempfile::tempdir()?;
        let db = Arc::new(open(dir.path()).await?);
        let snapshot = diverge(&db).await?;

        let (seen, go) = stop_at(seam);
        let restore = restoring(&db, &snapshot);
        reached(seen).await?;

        let session = db.session();
        let query = tokio::spawn(async move { edges(&session).await });
        let session = db.session();
        let program = tokio::spawn(async move {
            let rule = "CREATE RULE olds AS MATCH (a:Old)-[:NEXT]->(b:Gone) YIELD KEY a, KEY b";
            let result = session.locy(rule).await?;
            let rules = result.derived_rules().await?;
            anyhow::Ok(rules.get("olds").map_or(0, Vec::len))
        });
        let session = db.session();
        let write = tokio::spawn(async move {
            let tx = session.tx().await?;
            let created = "MATCH (n:Old) CREATE (:Seen {k: n.k})";
            tx.execute(created).await?;
            tx.commit().await?;
            anyhow::Ok(())
        });
        let changed = Arc::clone(&db);
        let declare = tokio::spawn(async move {
            let schema = changed.schema().label("Declared");
            schema.property("k", DataType::Int64).apply().await
        });
        let session = db.session();
        let statement = tokio::spawn(async move { session.run("CREATE LABEL Q (k INT)").await });
        let session = db.session();
        let fork = tokio::spawn(async move { edges(&session.fork("f").await?).await });

        tokio::time::sleep(WATCHED).await;
        let finished = [
            ("query", query.is_finished()),
            ("program", program.is_finished()),
            ("write", write.is_finished()),
            ("declaration", declare.is_finished()),
            ("CREATE LABEL", statement.is_finished()),
            ("fork", fork.is_finished()),
        ];
        for (what, finished) in finished {
            assert!(!finished, "{seam}: the {what} must wait for the restore");
        }
        drop(go);
        restore.await??;
        fail::remove(seam);

        assert_eq!(query.await??, restored(), "{seam}");
        assert_eq!(program.await??, 1, "{seam}");
        write.await??;
        declare.await??;
        statement.await??;
        assert_eq!(fork.await??, restored(), "{seam}: in the fork");
        let session = db.session();
        assert_eq!(vids(&session, "(n:Seen {k: 1})").await?.len(), 1, "{seam}");
        for label in ["Declared", "Q"] {
            assert!(db.label_exists(label).await?, "{seam}: {label}");
        }
        db.shutdown_in_place().await?;
    }
    Ok(())
}

/// Neither the rows of a cursor nor its end are an answer once the state it
/// began in is gone; what begins afterwards is not affected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cursor_ends_with_an_error_when_a_snapshot_is_restored() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    let snapshot = diverge(&db).await?;
    let session = db.session();
    let statement = "MATCH (a)-[:NEXT]->(b) RETURN b.k AS k";
    let cursor = session.query_with(statement).cursor().await?;
    db.restore_snapshot(&snapshot).await?;
    assert_overtaken(cursor.collect_remaining().await, "cursor");
    assert_eq!(edges(&session).await?, restored());
    Ok(())
}

/// The statement that restores the snapshot goes on in the restored state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_statement_that_restores_a_snapshot_succeeds() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    let snapshot = diverge(&db).await?;
    let session = db.session();
    session
        .run(&format!("CALL uni.admin.snapshot.restore('{snapshot}')"))
        .await?;
    assert_eq!(edges(&session).await?, restored());
    Ok(())
}

/// Without snapshots of its own, a transaction does not keep a restore out. It
/// reads and commits nothing afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_begun_before_a_restore_reads_and_commits_nothing() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open_without_ssi(dir.path()).await?;
    let snapshot = diverge(&db).await?;
    let session = db.session();
    let reads = session.tx().await?;
    let commits = db.session().tx().await?;
    commits.execute("CREATE (:Lost {k: 4})").await?;
    db.restore_snapshot(&snapshot).await?;

    let read = reads.query("MATCH (n:New) RETURN n.k AS k").await;
    assert_overtaken(read, "statement");
    reads.rollback();
    assert_overtaken(commits.commit().await, "commit");
    assert_eq!(vids(&session, "(n:Lost)").await?, Vec::<Vid>::new());
    assert_eq!(edges(&session).await?, restored());
    Ok(())
}

/// A bulk load whose rows were checked against the state from before a restore
/// waits for it, and is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bulk_load_that_commits_during_a_restore_is_refused() -> Result<()> {
    for seam in SEAMS {
        let dir = tempfile::tempdir()?;
        let db = Arc::new(open_without_ssi(dir.path()).await?);
        let snapshot = diverge(&db).await?;

        let (filled, is_filled) = oneshot::channel::<Vec<Vid>>();
        let (go_on, may_go_on) = oneshot::channel::<()>();
        let loader = Arc::clone(&db);
        let load = tokio::spawn(async move {
            let tx = loader.session().tx().await?;
            let mut bulk = tx.bulk_writer().build()?;
            let vids = bulk.insert_vertices("P", two_rows()).await?;
            let _ = filled.send(vids);
            may_go_on.await?;
            let outcome = bulk.commit().await;
            drop(tx);
            outcome
        });
        let loaded = is_filled.await?;

        let (seen, go) = stop_at(seam);
        let restore = restoring(&db, &snapshot);
        reached(seen).await?;
        let _ = go_on.send(());
        tokio::time::sleep(WATCHED).await;
        assert!(!load.is_finished(), "{seam}: the load must wait");
        drop(go);
        restore.await??;
        fail::remove(seam);

        let refused = load.await?.expect_err("rows checked against another state");
        let typed = refused.downcast_ref::<UniError>();
        assert!(
            matches!(typed, Some(UniError::StoreRestored)),
            "{seam}: {refused:?}"
        );
        assert_eq!(
            vids(&db.session(), "(n:P)").await?,
            Vec::<Vid>::new(),
            "{seam}"
        );
        for vid in loaded {
            assert_eq!(labels(&db, vid), None, "{seam}: {vid:?}");
        }
        assert_eq!(edges(&db.session()).await?, restored(), "{seam}");
        db.shutdown_in_place().await?;
    }
    Ok(())
}

/// A restore is refused while a bulk load publishes, and while the load is
/// completed in the background after its commit failed; then it runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_is_refused_until_a_bulk_load_is_published() -> Result<()> {
    const PUBLISH: &str = "bulk::commit::publish-table";
    const COMPLETE: &str = "bulk::commit::complete-publish";
    const REDRIVE: &str = "bulk::redrive::attempt";
    for in_background in [false, true] {
        let at = format!("in the background: {in_background}");
        let dir = tempfile::tempdir()?;
        let db = Arc::new(open_without_ssi(dir.path()).await?);
        let snapshot = diverge(&db).await?;

        let paused = if in_background {
            fail::cfg(PUBLISH, "1*return->off").unwrap();
            fail::cfg(COMPLETE, "return").unwrap();
            fail::cfg(REDRIVE, "return").unwrap();
            None
        } else {
            Some(stop_at(PUBLISH))
        };
        let loader = Arc::clone(&db);
        let load = tokio::spawn(async move {
            let tx = loader.session().tx().await?;
            let mut bulk = tx.bulk_writer().build()?;
            bulk.insert_vertices("P", two_rows()).await?;
            let outcome = bulk.commit().await;
            drop(tx);
            outcome
        });
        let (go, load) = match paused {
            Some((seen, go)) => {
                reached(seen).await?;
                (Some(go), Some(load))
            }
            None => {
                assert!(load.await?.is_err(), "{at}: premise");
                (None, None)
            }
        };

        let refused = db.restore_snapshot(&snapshot).await;
        assert!(
            matches!(&refused, Err(UniError::RestoreBlocked { reason })
                if reason.contains("bulk load")),
            "{at}: {refused:?}"
        );
        assert_eq!(edges(&db.session()).await?, replaced(), "{at}: untouched");

        drop(go);
        if let Some(load) = load {
            load.await??;
        }
        for seam in [PUBLISH, COMPLETE, REDRIVE] {
            fail::remove(seam);
        }
        // The background task ends a little after its rows can be seen.
        let until = Instant::now() + PATIENCE;
        while vids(&db.session(), "(n:P)").await?.len() != 2 {
            assert!(Instant::now() < until, "{at}: the load was not completed");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        loop {
            match db.restore_snapshot(&snapshot).await {
                Err(UniError::RestoreBlocked { .. }) if Instant::now() < until => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                ended => break ended?,
            }
        }
        assert_eq!(
            vids(&db.session(), "(n:P)").await?,
            Vec::<Vid>::new(),
            "{at}"
        );
        assert_eq!(edges(&db.session()).await?, restored(), "{at}");
        db.shutdown_in_place().await?;
    }
    Ok(())
}

/// A restore that fails half way leaves parts of two states: the handle serves
/// neither, and a reopen completes the restore.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_that_fails_part_way_leaves_nothing_to_read_until_a_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Arc::new(open(dir.path()).await?);
    let snapshot = diverge(&db).await?;

    let (seen, go) = stop_at(SEAMS[0]);
    fail::cfg(SEAMS[1], "panic").unwrap();
    let restore = restoring(&db, &snapshot);
    reached(seen).await?;
    let session = db.session();
    let waiting = tokio::spawn(async move { edges(&session).await });
    drop(go);
    assert!(restore.await?.is_err(), "premise");
    for seam in SEAMS {
        fail::remove(seam);
    }

    let session = db.session();
    for read in [waiting.await?, edges(&session).await] {
        let refused = read.expect_err("no state is whole");
        let typed = refused.downcast_ref::<UniError>();
        assert!(
            matches!(typed, Some(UniError::WriterFenced { reason })
                if reason.contains("restore of snapshot")),
            "{refused:?}"
        );
    }
    assert!(session.tx().await.is_err(), "nor is there one to write to");
    drop(session);
    // Its last flush is refused by the fence.
    let _ = db.shutdown_in_place().await;
    drop(db);

    let db = open(dir.path()).await?;
    assert_eq!(edges(&db.session()).await?, restored());
    Ok(())
}

/// Once it replaces the state, a restore goes on to its end without its caller:
/// one that drops the future of the call, or cancels the statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_restore_goes_on_when_its_caller_leaves() -> Result<()> {
    for seam in SEAMS {
        for by_statement in [false, true] {
            let at = format!("{seam}, by a statement: {by_statement}");
            let dir = tempfile::tempdir()?;
            let db = Arc::new(open(dir.path()).await?);
            let snapshot = diverge(&db).await?;
            let (seen, go) = stop_at(seam);
            if by_statement {
                let session = db.session();
                let cancel = session.cancel_handle();
                let call = format!("CALL uni.admin.snapshot.restore('{snapshot}')");
                let restore = tokio::spawn(async move { session.run(call).await });
                reached(seen).await?;
                cancel.cancel();
                let ended = restore.await?;
                assert!(matches!(ended, Err(UniError::Cancelled)), "{at}: {ended:?}");
            } else {
                let restore = restoring(&db, &snapshot);
                reached(seen).await?;
                restore.abort();
                assert!(restore.await.is_err_and(|e| e.is_cancelled()), "{at}");
            }

            let session = db.session();
            let query = tokio::spawn(async move { edges(&session).await });
            tokio::time::sleep(WATCHED).await;
            assert!(!query.is_finished(), "{at}: a query waits");
            drop(go);
            assert_eq!(query.await??, restored(), "{at}");
            fail::remove(seam);
            db.session().run("CREATE (:Seen {k: 1})").await?;
            db.shutdown_in_place().await?;
            drop(db);
            let db = open(dir.path()).await?;
            assert_eq!(edges(&db.session()).await?, restored(), "{at}: reopened");
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// A read-only handle moves to the restored state in one step too, with the
/// properties it had cached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_only_handle_follows_a_restore_in_one_step() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    let snapshot = diverge(&db).await?;
    let reader = open_reader(dir.path()).await?;
    let session = reader.session();
    assert_eq!(edges(&session).await?, replaced(), "premise");
    let statement = "MATCH (a)-[:NEXT]->(b) RETURN b.k AS k";
    let cursor = session.query_with(statement).cursor().await?;

    db.restore_snapshot(&snapshot).await?;
    assert_eq!(edges(&session).await?, restored());
    assert_eq!(count(&session, "(:Old)-[r:NEXT]->(:Gone)").await?, 1);
    assert_overtaken(cursor.collect_remaining().await, "cursor");
    reader.shutdown().await?;
    db.shutdown().await?;
    Ok(())
}
