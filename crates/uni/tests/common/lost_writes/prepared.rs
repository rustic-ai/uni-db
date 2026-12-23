// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Prepared statements bound to a transaction obey its state.

// Rust guideline compliant

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use uni_db::{Uni, UniConfig, UniError, Value};

use super::{scalar, write};

const COUNT_N: &str = "MATCH (n:N) RETURN count(n)";

/// a prepared statement run after its transaction ended is an error; it
/// does not report a write that is then lost.
#[tokio::test]
async fn prepared_after_the_transaction_ended_is_refused() -> Result<()> {
    let mut wrong = Vec::new();
    for end in ["commit", "rollback"] {
        for kind in ["cypher", "locy"] {
            let db = Uni::in_memory().build().await?;
            write(&db, &["CREATE (:Seed {k: 1})"]).await?;
            let tx = db.session().tx().await?;
            let statement = "MATCH (s:Seed) CREATE (:N {k: s.k})";
            let outcome = if kind == "cypher" {
                let p = tx.prepare(statement).await?;
                if end == "commit" {
                    tx.commit().await?;
                } else {
                    tx.rollback()
                }
                p.execute(&[]).await.map(|_| ()).map_err(|e| e.to_string())
            } else {
                let p = tx.prepare_locy(statement).await?;
                if end == "commit" {
                    tx.commit().await?;
                } else {
                    tx.rollback()
                }
                p.execute(&[]).await.map(|_| ()).map_err(|e| e.to_string())
            };
            let stored = scalar(&db, COUNT_N).await?;
            match outcome {
                Ok(()) => wrong.push(format!("{kind} after {end}: Ok, {stored:?} nodes stored")),
                Err(e) => eprintln!("{kind} after {end}: refused: {e}"),
            }
        }
    }
    assert!(wrong.is_empty(), "want an error\n{}", wrong.join("\n"));
    Ok(())
}

/// Fails on its third row, after two writes.
const HALF: &str = "UNWIND [1, 1, 0] AS d CREATE (:N {k: 1 / d})";

/// a statement that failed makes its transaction rollback-only, prepared
/// or not; half of it is never committed.
#[tokio::test]
async fn failed_prepared_statement_poisons_the_transaction() -> Result<()> {
    let mut wrong = Vec::new();
    for kind in ["execute (control)", "prepare", "prepare_locy"] {
        let db = Uni::in_memory().build().await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:Before)").await?;
        let failed = match kind {
            "prepare" => tx.prepare(HALF).await?.execute(&[]).await.map(|_| ()),
            "prepare_locy" => tx.prepare_locy(HALF).await?.execute(&[]).await.map(|_| ()),
            _ => tx.execute(HALF).await.map(|_| ()),
        };
        assert!(failed.is_err(), "{kind}: precondition: the statement fails");
        let committed = tx.commit().await.map(|_| ()).map_err(|e| e.to_string());
        let stored = scalar(&db, "MATCH (n) RETURN count(n)").await?;
        eprintln!("{kind}: commit {committed:?}, {stored:?} nodes");
        if committed.is_ok() || stored != Value::Int(0) {
            wrong.push(format!(
                "{kind}: commit {committed:?}, {stored:?} nodes stored"
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "want a refused commit\n{}",
        wrong.join("\n")
    );
    Ok(())
}

/// how much of a failing statement reaches
/// the transaction. Uses a UNIQUE violation, which is found row by row.
#[tokio::test]
async fn failed_prepared_statement_leaves_no_rows() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(
        &db,
        &[
            "CREATE LABEL N (k INT)",
            "CREATE CONSTRAINT u ON (n:N) ASSERT n.k IS UNIQUE",
        ],
    )
    .await?;
    let tx = db.session().tx().await?;
    tx.prepare("UNWIND [1, 2, 1] AS k CREATE (:N {k: k})")
        .await?
        .execute(&[])
        .await
        .expect_err("precondition: a duplicate key");
    let committed = tx.commit().await.map(|_| ()).map_err(|e| e.to_string());
    assert_eq!(
        (committed.is_err(), scalar(&db, COUNT_N).await?),
        (true, Value::Int(0)),
        "(commit refused, nodes stored); commit was {committed:?}"
    );
    Ok(())
}

/// a prepared `FOR UPDATE` takes the lock the live statement takes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_for_update_takes_the_lock() -> Result<()> {
    let statement = "MATCH (c:C {id: 'x'}) FOR UPDATE RETURN c.n";
    let mut blocked = Vec::new();
    for prepared in [false, true] {
        let db = Uni::in_memory().build().await?;
        write(&db, &["CREATE (:C {id: 'x', n: 0})"]).await?;
        let holder = db.session().tx().await?;
        if prepared {
            holder.prepare(statement).await?.execute(&[]).await?;
        } else {
            holder.query(statement).await?;
        }
        let other = db.session().tx().await?;
        blocked.push(
            tokio::time::timeout(Duration::from_millis(700), other.query(statement))
                .await
                .is_err(),
        );
    }
    assert_eq!(
        blocked,
        [true, true],
        "second FOR UPDATE blocks: [live, prepared]"
    );
    Ok(())
}

/// A transaction that ended without a commit or rollback, expired, was
/// cancelled, or already had a failed statement refuses its prepared
/// statements as it does its live ones.
#[tokio::test]
async fn prepared_statements_obey_every_transaction_state() -> Result<()> {
    let mut wrong = Vec::new();
    for state in ["dropped", "expired", "rollback-only", "cancelled"] {
        for kind in ["cypher", "locy"] {
            let db = Uni::in_memory().build().await?;
            write(&db, &["CREATE (:Seed {k: 1})"]).await?;
            let session = db.session();
            let tx = if state == "expired" {
                session
                    .tx_with()
                    .timeout(Duration::from_millis(300))
                    .start()
                    .await?
            } else {
                session.tx().await?
            };
            let statement = "MATCH (s:Seed) CREATE (:N {k: s.k})";
            let (cypher, locy) = if kind == "cypher" {
                (Some(tx.prepare(statement).await?), None)
            } else {
                (None, Some(tx.prepare_locy(statement).await?))
            };
            let tx = match state {
                "dropped" => {
                    drop(tx);
                    None
                }
                "expired" => {
                    tokio::time::sleep(Duration::from_millis(350)).await;
                    Some(tx)
                }
                "rollback-only" => {
                    tx.execute("RETURN nope").await.expect_err("bad statement");
                    Some(tx)
                }
                _ => {
                    tx.cancel();
                    Some(tx)
                }
            };
            let outcome = match (&cypher, &locy) {
                (Some(p), _) => p.execute(&[]).await.map(|_| ()),
                (_, Some(p)) => p.execute(&[]).await.map(|_| ()),
                _ => unreachable!(),
            };
            let expected = match (&outcome, state) {
                (Err(UniError::TransactionAlreadyCompleted), "dropped")
                | (Err(UniError::TransactionExpired { .. }), "expired")
                | (Err(UniError::TransactionRollbackOnly), "rollback-only")
                | (Err(_), "cancelled") => true,
                _ => false,
            };
            if !expected {
                wrong.push(format!("{kind}, {state}: {outcome:?}"));
            }
            // The cancelled Locy program wrote nothing, so nothing is half done
            // and the commit may go ahead; the rows stored are checked below.
            let wrote_nothing = kind == "locy" && state == "cancelled";
            if let Some(tx) = tx
                && tx.commit().await.is_ok()
                && !wrote_nothing
            {
                wrong.push(format!("{kind}, {state}: the commit was accepted"));
            }
            let stored = scalar(&db, COUNT_N).await?;
            if stored != Value::Int(0) {
                wrong.push(format!("{kind}, {state}: {stored:?} nodes stored"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A Locy program run directly in a transaction obeys its state too: a
/// failed one makes the transaction rollback-only, and none runs in a
/// transaction that is.
#[tokio::test]
async fn locy_programs_obey_the_transaction_state() -> Result<()> {
    let mut wrong = Vec::new();
    for kind in ["locy", "locy_with.run", "locy_with.profile"] {
        let run = async |tx: &uni_db::Transaction, program: &str| match kind {
            "locy" => tx.locy(program).await.map(|_| ()),
            "locy_with.run" => tx.locy_with(program).run().await.map(|_| ()),
            _ => tx.locy_with(program).profile().await.map(|_| ()),
        };
        let db = Uni::in_memory().build().await?;
        let tx = db.session().tx().await?;
        tx.execute("CREATE (:Before)").await?;
        run(&tx, HALF).await.expect_err("precondition: it fails");
        if tx.commit().await.is_ok() {
            wrong.push(format!("{kind}: a failed program was committed"));
        }
        let tx = db.session().tx().await?;
        tx.execute("RETURN nope").await.expect_err("bad statement");
        let after = run(&tx, "CREATE (:N {k: 1})").await;
        if !matches!(after, Err(UniError::TransactionRollbackOnly)) {
            wrong.push(format!("{kind} in a rollback-only transaction: {after:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A statement whose future is dropped part way leaves half its rows in the
/// transaction, so the transaction must not commit.
#[tokio::test]
async fn a_statement_dropped_part_way_poisons_the_transaction() -> Result<()> {
    let mut wrong = Vec::new();
    for kind in ["execute", "prepare"] {
        let dir = tempfile::tempdir()?;
        let db = Uni::open(dir.path().to_str().expect("utf-8 path"))
            .config(UniConfig {
                tx_id_reservoir_batch: 1,
                ..UniConfig::default()
            })
            .build()
            .await?;
        let tx = db.session().tx().await?;
        let statement = "UNWIND range(1, 500) AS i CREATE (:N {k: i})";
        let prepared = tx.prepare(statement).await?;
        let mut run: std::pin::Pin<Box<dyn Future<Output = uni_db::Result<()>> + Send>> =
            if kind == "prepare" {
                Box::pin(async { prepared.execute(&[]).await.map(|_| ()) })
            } else {
                Box::pin(async { tx.execute(statement).await.map(|_| ()) })
            };
        let mut part_way = false;
        while !part_way {
            match futures::poll!(&mut run) {
                std::task::Poll::Pending => {
                    part_way = tx.is_dirty();
                    tokio::task::yield_now().await;
                }
                std::task::Poll::Ready(r) => panic!("{kind}: never pending while dirty: {r:?}"),
            }
        }
        drop(run);
        let committed = tx.commit().await.map(|_| ());
        let stored = scalar(&db, COUNT_N).await?;
        if committed.is_ok() || stored != Value::Int(0) {
            wrong.push(format!(
                "{kind}: commit {committed:?}, {stored:?} of 500 rows"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A Locy program that failed, or a read that was dropped, before anything was
/// written leaves the transaction usable: there is no half of it to commit.
#[tokio::test]
async fn a_failure_that_wrote_nothing_leaves_the_transaction_usable() -> Result<()> {
    // On disk and flushed, so the dropped read is waiting for storage.
    let dir = tempfile::tempdir()?;
    let db = Uni::open(dir.path().to_str().expect("utf-8 path"))
        .build()
        .await?;
    write(&db, &["UNWIND range(1, 500) AS i CREATE (:Seed {k: i})"]).await?;
    db.flush().await?;
    let tx = db.session().tx().await?;
    let bad = "QUERY undefined_rule RETURN k";
    tx.locy(bad).await.expect_err("an undefined rule");
    let prepared = tx
        .prepare_locy("MATCH (s:Seed) CREATE (:N {k: $k})")
        .await?;
    prepared.execute(&[]).await.expect_err("no $k");
    {
        let mut read = Box::pin(tx.query("MATCH (s:Seed) RETURN sum(s.k)"));
        assert!(futures::poll!(&mut read).is_pending(), "precondition");
    }
    tx.execute("CREATE (:N {k: 1})").await?;
    tx.commit().await?;
    assert_eq!(scalar(&db, COUNT_N).await?, Value::Int(1));
    Ok(())
}

/// A commit racing a prepared statement on another task: the statement's rows
/// are all committed and it returns Ok, or it returns an error and none is. A
/// rollback stores none, also of a statement that returned Ok before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_racing_a_prepared_statement_loses_nothing() -> Result<()> {
    const ROWS: i64 = 200;
    let mut wrong = Vec::new();
    for round in 0..40_u64 {
        let db = Uni::in_memory().build().await?;
        let tx = db.session().tx().await?;
        let prepared = Arc::new(
            tx.prepare("UNWIND range(1, 200) AS i CREATE (:N {k: i})")
                .await?,
        );
        let started = Arc::new(tokio::sync::Notify::new());
        let statement = tokio::spawn({
            let (prepared, started) = (Arc::clone(&prepared), Arc::clone(&started));
            async move {
                started.notify_one();
                prepared.execute(&[]).await.map(|_| ())
            }
        });
        started.notified().await;
        tokio::time::sleep(Duration::from_micros(round * 100)).await;
        let rolled_back = round % 4 == 3;
        let committed = if rolled_back {
            tx.rollback();
            false
        } else {
            tx.commit().await.is_ok()
        };
        let ran = statement.await?;
        let stored = scalar(&db, COUNT_N).await?;
        let want = if ran.is_ok() && committed { ROWS } else { 0 };
        if stored != Value::Int(want) || (ran.is_ok() && !committed && !rolled_back) {
            wrong.push(format!(
                "round {round}: statement {ran:?}, committed {committed}, {stored:?} stored"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A commit does not wait for good on a statement whose future is held but no
/// longer polled: it fails, and commits nothing.
#[tokio::test]
async fn a_commit_gives_up_on_a_statement_that_does_not_end() -> Result<()> {
    let db = Uni::in_memory()
        .config(UniConfig {
            commit_timeout: Duration::from_millis(200),
            ..UniConfig::default()
        })
        .build()
        .await?;
    let tx = db.session().tx().await?;
    let prepared = tx
        .prepare("UNWIND range(1, 5000) AS i CREATE (:N {k: i})")
        .await?;
    let mut held = Box::pin(prepared.execute(&[]));
    assert!(futures::poll!(&mut held).is_pending(), "precondition");
    let committed = tx.commit().await.map(|_| ());
    assert!(
        matches!(committed, Err(UniError::CommitTimeout { .. })),
        "{committed:?}"
    );
    let ran = held.await.map(|_| ());
    assert!(
        matches!(ran, Err(UniError::TransactionAlreadyCompleted)),
        "{ran:?}"
    );
    assert_eq!(scalar(&db, COUNT_N).await?, Value::Int(0));
    Ok(())
}

/// A statement running while its transaction rolls back does not return Ok.
#[tokio::test]
async fn a_statement_rolled_back_under_returns_an_error() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    let prepared = tx
        .prepare("UNWIND range(1, 5000) AS i CREATE (:N {k: i})")
        .await?;
    let mut held = Box::pin(prepared.execute(&[]));
    assert!(futures::poll!(&mut held).is_pending(), "precondition");
    tx.rollback();
    let ran = held.await.map(|_| ());
    assert!(
        matches!(ran, Err(UniError::TransactionAlreadyCompleted)),
        "{ran:?}"
    );
    assert_eq!(scalar(&db, COUNT_N).await?, Value::Int(0));
    Ok(())
}

/// A cursor over a write runs as it is drained: drained after the transaction
/// ended it is refused, and an error part way refuses the commit.
#[tokio::test]
async fn a_write_cursor_obeys_the_transaction_state() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    let mut cursor = tx
        .query_with("CREATE (n:N {k: 1}) RETURN n.k")
        .cursor()
        .await?;
    tx.commit().await?;
    let drained = drain(&mut cursor).await;
    let stored = scalar(&db, COUNT_N).await?;
    assert!(
        drained.is_err() && stored == Value::Int(0),
        "after commit: {drained:?}, {stored:?} nodes stored"
    );

    let tx = db.session().tx().await?;
    let mut cursor = tx.query_with(HALF).cursor().await?;
    drain(&mut cursor)
        .await
        .expect_err("precondition: it fails");
    let committed = tx.commit().await.map(|_| ());
    let stored = scalar(&db, COUNT_N).await?;
    assert!(
        committed.is_err() && stored == Value::Int(0),
        "a failed cursor: commit {committed:?}, {stored:?} nodes stored"
    );
    Ok(())
}

async fn drain(cursor: &mut uni_query::QueryCursor) -> uni_db::Result<usize> {
    let mut rows = 0;
    while let Some(batch) = cursor.next_batch().await {
        rows += batch?.len();
    }
    Ok(rows)
}

/// The row lock a prepared `FOR UPDATE` takes, bound parameters included, is
/// released when its transaction ends, whether or not the handle lives on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prepared_for_update_lock_ends_with_its_transaction() -> Result<()> {
    let statement = "MATCH (c:C {id: $id}) FOR UPDATE RETURN c.n";
    let db = Uni::in_memory().build().await?;
    write(&db, &["CREATE (:C {id: 'x', n: 0})"]).await?;
    let locked = async |id: &str| -> Result<bool> {
        let tx = db.session().tx().await?;
        let query = tx.query_with(statement).param("id", id).fetch_all();
        Ok(tokio::time::timeout(Duration::from_millis(700), query)
            .await
            .is_err())
    };
    let holder = db.session().tx().await?;
    let prepared = holder.prepare(statement).await?;
    prepared.execute(&[("id", Value::from("x"))]).await?;
    assert!(locked("x").await?, "held while the transaction is open");
    assert!(!locked("y").await?, "only the bound key is locked");
    holder.rollback();
    assert!(!locked("x").await?, "released at rollback");
    prepared
        .execute(&[("id", Value::from("x"))])
        .await
        .expect_err("the transaction ended");
    assert!(!locked("x").await?, "a refused statement locks nothing");
    Ok(())
}
