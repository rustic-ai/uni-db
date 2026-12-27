// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A crash while a property is renamed or dropped leaves a readable store.
//!
//! The tables change first, one after another, then a manifest names them, then
//! the catalog is saved. Until the manifest is published the next open undoes
//! the change; from then on it completes the catalog.
//!
//! fail-rs's registry is process-global; nextest runs each test in its own
//! process.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use uni_db::{Session, Uni, UniError, Value};

use super::labels_follow_the_rows_read_resilience::{open, open_reader, reached, stop_at};
use crate::crash_harness;

const CHILD: &str = "bugs::property_change_crash_resilience::property_change_abort_child";

/// Where a crash falls, and whether the change has happened once the store is
/// open again.
const SEAMS: [(&str, bool); 3] = [
    ("property-change::after-table", false),
    ("property-change::after-publish", true),
    ("schema::save::before-put", true),
];

/// `Same` is a label and a relationship type, which share their properties.
const CHANGES: [&str; 6] = [
    "ALTER LABEL Doc RENAME PROPERTY a TO c",
    "ALTER LABEL Doc DROP PROPERTY a",
    "ALTER EDGE TYPE REL RENAME PROPERTY a TO c",
    "ALTER EDGE TYPE REL DROP PROPERTY a",
    "ALTER LABEL Same RENAME PROPERTY a TO c",
    "ALTER EDGE TYPE Same DROP PROPERTY a",
];

type Props = HashMap<String, Value>;

/// The properties of the node and of the relationship that `change` is about,
/// or is beside, without the nulls.
async fn both(session: &Session, change: &str) -> Result<[Props; 2]> {
    let pattern = if change.contains(" Same ") {
        "(d:Same)-[r:Same]->()"
    } else {
        "(d:Doc)-[r:REL]->()"
    };
    let statement = format!("MATCH {pattern} RETURN properties(d) AS d, properties(r) AS r");
    let result = session.query(&statement).await?;
    assert_eq!(result.rows().len(), 1);
    let of = |name: &str| match result.rows()[0].value(name) {
        Some(Value::Map(props)) => props
            .iter()
            .filter(|(_, v)| !v.is_null())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        other => panic!("not a map: {other:?}"),
    };
    Ok([of("d"), of("r")])
}

fn row(name: Option<&str>) -> Props {
    let mut props = Props::from([("k".to_string(), Value::Int(1))]);
    if let Some(name) = name {
        props.insert(name.to_string(), Value::String("x".to_string()));
    }
    props
}

/// What `change` leaves of both, or what was there when it did not happen.
fn expected(change: &str, happened: bool) -> [Props; 2] {
    let changed = row(change.contains("RENAME").then_some("c"));
    match (happened, change.contains("LABEL")) {
        (true, _) if change.contains(" Same ") => [changed.clone(), changed],
        (false, _) => [row(Some("a")), row(Some("a"))],
        (true, true) => [changed, row(Some("a"))],
        (true, false) => [row(Some("a")), changed],
    }
}

async fn create(session: &Session) -> Result<()> {
    session.run("CREATE LABEL Doc (k INT, a STRING)").await?;
    session
        .run("CREATE EDGE TYPE REL (k INT, a STRING) FROM Doc TO Doc")
        .await?;
    session
        .run("CREATE (d:Doc {k: 1, a: 'x'})-[:REL {k: 1, a: 'x'}]->(d)")
        .await?;
    session.run("CREATE LABEL Same (k INT, a STRING)").await?;
    session
        .run("CREATE EDGE TYPE Same FROM Same TO Same")
        .await?;
    session
        .run("CREATE (d:Same {k: 1, a: 'x'})-[:Same {k: 1, a: 'x'}]->(d)")
        .await?;
    Ok(())
}

/// Child entry point of the crash test; does nothing when run directly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "crash-harness child; driven by its parent test"]
async fn property_change_abort_child() -> Result<()> {
    let Some((scenario, path)) = crash_harness::child_env() else {
        return Ok(());
    };
    let (seam, change) = scenario.split_once('|').expect("a seam and a change");
    if !CHANGES.contains(&change) {
        crash_harness::unknown_scenario(CHILD, &scenario);
    }
    let db = open(&path).await?;
    let session = db.session();
    create(&session).await?;
    crash_harness::abort_at(seam);
    session.run(change).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_while_a_property_changes_leaves_a_readable_store() -> Result<()> {
    for (seam, happened) in SEAMS {
        for change in CHANGES {
            let at = format!("{change}, crashed at {seam}");
            let dir = tempfile::tempdir()?;
            let path = dir.path();
            crash_harness::run_child_async(CHILD, &format!("{seam}|{change}"), path).await;

            let rows = expected(change, happened);
            // Reads what the crash left and settles nothing.
            let reader = open_reader(path).await?;
            assert_eq!(both(&reader.session(), change).await?, rows, "{at}: reader");
            reader.shutdown().await?;
            for open_again in ["first", "second"] {
                let db = open(path).await?;
                let session = db.session();
                assert_eq!(
                    both(&session, change).await?,
                    rows,
                    "{at}: {open_again} open"
                );
                db.shutdown().await?;
            }

            // The store takes the change again, or the opposite one.
            let db = open(path).await?;
            let session = db.session();
            if happened {
                let (alter, _) = change
                    .split_once(" RENAME")
                    .or_else(|| change.split_once(" DROP"))
                    .expect("a rename or a drop");
                let add = format!("{alter} ADD PROPERTY a STRING");
                session.run(&add).await?;
                assert_eq!(both(&session, change).await?, rows, "{at}: declared again");
            } else {
                session.run(change).await?;
                assert_eq!(
                    both(&session, change).await?,
                    expected(change, true),
                    "{at}"
                );
            }
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// What runs beside a change reads the rows and the names of before it or of
/// after it: it waits, or it ends with an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_change_is_one_step_for_what_runs_beside_it() -> Result<()> {
    let change = CHANGES[0];
    for seam in [
        "property-change::after-table",
        "property-change::after-publish",
    ] {
        let dir = tempfile::tempdir()?;
        let db = Arc::new(open(dir.path()).await?);
        create(&db.session()).await?;
        db.flush().await?;
        let reader = open_reader(dir.path()).await?;
        let begun = db
            .session()
            .query_with("MATCH (d:Doc) RETURN d.a AS a")
            .cursor()
            .await?;

        let (seen, go) = stop_at(seam);
        let session = db.session();
        let changing = tokio::spawn(async move { session.run(change).await });
        reached(seen).await?;

        let session = db.session();
        let query = tokio::spawn(async move { both(&session, change).await });
        let session = db.session();
        let write = tokio::spawn(async move { session.run("MATCH (d:Doc) SET d.c = 'x'").await });
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!query.is_finished(), "{seam}: a query waits");
        assert!(!write.is_finished(), "{seam}: a write waits");
        // The catalog is not saved yet, so another handle stays where it was.
        let before = expected(change, false);
        assert_eq!(
            both(&reader.session(), change).await?,
            before,
            "{seam}: reader"
        );

        drop(go);
        changing.await??;
        fail::remove(seam);
        let after = expected(change, true);
        assert_eq!(query.await??, after, "{seam}");
        write.await??;
        let ended = begun.collect_remaining().await;
        assert!(
            matches!(ended, Err(UniError::StoreRestored)),
            "{seam}: {ended:?}"
        );
        assert_eq!(
            both(&reader.session(), change).await?,
            after,
            "{seam}: reader"
        );
        reader.shutdown().await?;
        db.shutdown_in_place().await?;
    }
    Ok(())
}

/// A step that fails leaves nothing to read or write until the store is open
/// again, and then either all of the change or none of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_change_that_fails_part_way_is_settled_at_the_next_open() -> Result<()> {
    let change = CHANGES[0];
    for (seam, happened) in &SEAMS[..2] {
        let dir = tempfile::tempdir()?;
        let db = open(dir.path()).await?;
        create(&db.session()).await?;
        fail::cfg(*seam, "panic").unwrap();
        let failed = db.session().run(change).await;
        fail::remove(seam);
        assert!(failed.is_err(), "{seam}: {failed:?}");
        let refused = db.session().query("MATCH (d:Doc) RETURN d.k AS k").await;
        let Err(UniError::WriterFenced { reason }) = refused else {
            panic!("{seam}: {refused:?}");
        };
        assert!(
            reason.contains("rename of property 'a' of 'Doc'"),
            "{seam}: {reason}"
        );
        // It holds the files until the last handle is gone.
        let _ = db.shutdown_in_place().await;
        drop(db);
        let db = open(dir.path()).await?;
        let rows = expected(change, *happened);
        assert_eq!(both(&db.session(), change).await?, rows, "{seam}");
        db.shutdown().await?;
    }
    Ok(())
}

/// How a caller leaves a statement that runs.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Leaves {
    /// Its future is dropped.
    Dropped,
    /// `Session::cancel`.
    Canceled,
    /// The deadline of the statement passes.
    TimedOut,
}

const LEAVES: [Leaves; 3] = [Leaves::Dropped, Leaves::Canceled, Leaves::TimedOut];

/// Long enough for a statement to get to where a test stops it.
const DEADLINE: Duration = Duration::from_secs(5);

/// Runs `change`, waits for `there`, and leaves it.
async fn leave(
    db: &Arc<Uni>,
    change: &'static str,
    there: impl Future<Output = Result<()>>,
    how: Leaves,
) -> Result<()> {
    let session = db.session();
    let cancel = session.cancel_handle();
    let running = tokio::spawn(async move {
        let tx = session.tx().await?;
        let mut statement = tx.query_with(change);
        if how == Leaves::TimedOut {
            statement = statement.timeout(DEADLINE);
        }
        statement.fetch_all().await
    });
    there.await?;
    match how {
        Leaves::Dropped => running.abort(),
        Leaves::Canceled => cancel.cancel(),
        Leaves::TimedOut => {}
    }
    let ended = running.await;
    let as_told = match how {
        Leaves::Dropped => ended.as_ref().is_err_and(|e| e.is_cancelled()),
        Leaves::Canceled => matches!(ended, Ok(Err(UniError::Cancelled))),
        Leaves::TimedOut => matches!(ended, Ok(Err(UniError::Timeout { .. }))),
    };
    assert!(as_told, "{how:?}: {ended:?}");
    Ok(())
}

/// Once tables change, the change goes on to its end without its caller, and
/// the handle with it. It fenced every session of the handle, and on a large
/// store the next attempt ended in the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_change_goes_on_when_its_caller_leaves() -> Result<()> {
    let change = CHANGES[0];
    for (seam, _) in &SEAMS[..2] {
        for how in LEAVES {
            let at = format!("{how:?} at {seam}");
            let dir = tempfile::tempdir()?;
            let db = Arc::new(open(dir.path()).await?);
            create(&db.session()).await?;
            let (seen, go) = stop_at(seam);
            leave(&db, change, reached(seen), how).await?;

            let session = db.session();
            let query = tokio::spawn(async move { both(&session, change).await });
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(!query.is_finished(), "{at}: a query waits");
            drop(go);
            assert_eq!(query.await??, expected(change, true), "{at}");
            fail::remove(seam);
            db.session().run("MATCH (d:Doc) SET d.k = 1").await?;
            db.shutdown_in_place().await?;
            drop(db);
            let db = open(dir.path()).await?;
            let rows = both(&db.session(), change).await?;
            assert_eq!(rows, expected(change, true), "{at}: reopened");
            db.shutdown().await?;
        }
    }
    Ok(())
}

/// A caller that leaves while the change still waits for its turn leaves
/// everything as it was, and nothing in the way of the next one.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_change_whose_caller_leaves_before_it_began_never_was() -> Result<()> {
    let change = CHANGES[0];
    let seam = "schema::save::before-put";
    for how in LEAVES {
        let dir = tempfile::tempdir()?;
        let db = Arc::new(open(dir.path()).await?);
        create(&db.session()).await?;
        // A schema change that runs is what the change waits for.
        let (seen, go) = stop_at(seam);
        let session = db.session();
        let declaring =
            tokio::spawn(async move { session.run("CREATE LABEL Other (k INT)").await });
        reached(seen).await?;
        let waits = async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(())
        };
        leave(&db, change, waits, how).await?;
        drop(go);
        declaring.await??;
        fail::remove(seam);

        let rows = both(&db.session(), change).await?;
        assert_eq!(rows, expected(change, false), "{how:?}");
        db.session().run(change).await?;
        let rows = both(&db.session(), change).await?;
        assert_eq!(rows, expected(change, true), "{how:?}: run again");
        db.shutdown_in_place().await?;
    }
    Ok(())
}

/// Closing the database waits for a change that goes on without its caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_shutdown_waits_for_a_change_without_a_caller() -> Result<()> {
    let change = CHANGES[0];
    let seam = SEAMS[0].0;
    let dir = tempfile::tempdir()?;
    let db = Arc::new(open(dir.path()).await?);
    create(&db.session()).await?;
    let (seen, go) = stop_at(seam);
    leave(&db, change, reached(seen), Leaves::Dropped).await?;
    let closing = Arc::clone(&db);
    let closing = tokio::spawn(async move { closing.shutdown_in_place().await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!closing.is_finished(), "the change is not at its end");
    drop(go);
    closing.await??;
    fail::remove(seam);
    assert_eq!(db.background_task_count(), 0);
    drop(db);
    let db = open(dir.path()).await?;
    assert_eq!(both(&db.session(), change).await?, expected(change, true));
    db.shutdown().await?;
    Ok(())
}

/// A handle opened for reading while a change ends has the rows and the names of
/// one state. It read the manifest and the old catalog, then found the intent
/// gone, and kept the old names over the new tables.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_reader_opened_while_a_change_ends_reads_one_state() -> Result<()> {
    const OPENING: &str = "property-change::recover-has-intent";
    let change = CHANGES[0];
    for (seam, _) in SEAMS {
        let dir = tempfile::tempdir()?;
        let db = Arc::new(open(dir.path()).await?);
        create(&db.session()).await?;
        db.flush().await?;
        let (seen, go) = stop_at(seam);
        let session = db.session();
        let changing = tokio::spawn(async move { session.run(change).await });
        reached(seen).await?;

        let (seen, read_on) = stop_at(OPENING);
        let path = dir.path().to_path_buf();
        let opening = tokio::spawn(async move { open_reader(&path).await });
        reached(seen).await?;
        drop(go);
        changing.await??;
        fail::remove(seam);
        drop(read_on);
        let reader = opening.await??;
        fail::remove(OPENING);
        let rows = both(&reader.session(), change).await?;
        assert_eq!(rows, expected(change, true), "{seam}");
        reader.shutdown().await?;
        db.shutdown_in_place().await?;
    }
    Ok(())
}
