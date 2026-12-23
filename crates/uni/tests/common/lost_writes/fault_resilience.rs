// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Every durable or staged write of a load or a statement, failed once: the
//! operation fails, the state is unchanged, a retry succeeds, and a reopened
//! database agrees.
//!
//! The retry is the step that exposes state changed before its write: "failed
//! and unchanged" alone passes when a retry is falsely refused.

#![cfg(feature = "failpoints")]

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_db::api::bulk::EdgeData;
use uni_db::{DataType, Uni, UniError, Value, Vid};

use super::{rows, write};

/// What an operation of [`CASES`] does.
#[derive(Debug, Clone, Copy)]
enum Op {
    /// Bulk-load two vertices and an edge between them. With `true` the
    /// failed call is repeated on the same load, which must still take it.
    Bulk { same_load: bool },
    /// Append three vertices through the streaming appender.
    Append,
    /// Add to the counter of a flushed edge.
    SetEdge,
    /// The same through a prepared statement.
    SetEdgePrepared,
    /// Add to that counter, then flush.
    Flush,
}

/// `(operation, failpoint, its action)`.
const CASES: &[(Op, &str, &str)] = &[
    (
        Op::Bulk { same_load: true },
        "bulk::insert::allocate-ids",
        "1*return",
    ),
    (Op::Append, "bulk::insert::allocate-ids", "1*return"),
    // The label table, then the main vertices table.
    (
        Op::Bulk { same_load: false },
        "bulk::stage-table",
        "1*return",
    ),
    (
        Op::Bulk { same_load: false },
        "bulk::stage-table",
        "1*off->1*return",
    ),
    // The main edges table, then the two delta tables.
    (
        Op::Bulk { same_load: false },
        "bulk::stage-table",
        "2*off->1*return",
    ),
    (
        Op::Bulk { same_load: false },
        "bulk::stage-table",
        "3*off->1*return",
    ),
    (
        Op::Bulk { same_load: false },
        "bulk::stage-table",
        "4*off->1*return",
    ),
    (Op::Append, "bulk::stage-table", "1*return"),
    (Op::Append, "bulk::stage-table", "1*off->1*return"),
    (
        Op::Bulk { same_load: false },
        "bulk::commit::before-commit-point",
        "1*return",
    ),
    (Op::SetEdge, "writer::edge-crdt-read", "1*return"),
    (Op::SetEdgePrepared, "writer::edge-crdt-read", "1*return"),
    (Op::SetEdge, "wal::put-landed-then-fail", "1*return"),
    (Op::SetEdgePrepared, "wal::put-landed-then-fail", "1*return"),
    (Op::Flush, "flush::rotate-fail", "1*return"),
];

fn props(k: i64) -> HashMap<String, Value> {
    HashMap::from([("k".to_string(), Value::Int(k))])
}

fn counter(actor: &str) -> Result<Value> {
    let mut c = uni_crdt::GCounter::new();
    c.increment(actor, 1);
    Ok(serde_json::to_value(uni_crdt::Crdt::GCounter(c))?.into())
}

async fn seed(db: &Uni) -> Result<()> {
    db.schema()
        .label("P")
        .property("k", DataType::Int64)
        .edge_type("E", &["P"], &["P"])
        .property("k", DataType::Int64)
        .property_nullable(
            "c",
            DataType::Crdt(uni_common::core::schema::CrdtType::GCounter),
        )
        .apply()
        .await?;
    write(
        db,
        &[
            "CREATE CONSTRAINT p ON (p:P) ASSERT p.k IS UNIQUE",
            "CREATE CONSTRAINT e ON ()-[e:E]-() ASSERT e.k IS UNIQUE",
        ],
    )
    .await?;
    let tx = db.session().tx().await?;
    tx.execute_with("CREATE (:P {k: 0})-[:E {k: 0, c: $c}]->(:P {k: 1})")
        .param("c", counter("seed")?)
        .run()
        .await?;
    tx.commit().await?;
    db.flush().await?;
    Ok(())
}

/// Everything a reader sees, through the label and the label-less tables and
/// through a traversal, with the actors of each edge's counter.
async fn observe(db: &Uni) -> Result<String> {
    let mut seen = Vec::new();
    for q in [
        "MATCH (n:P) RETURN n.k ORDER BY n.k",
        "MATCH (n) RETURN n.k ORDER BY n.k",
        "MATCH ()-[e:E]->() RETURN e.k ORDER BY e.k",
        "MATCH (a:P)-[e]->(b:P) RETURN a.k, e.k, b.k ORDER BY e.k",
    ] {
        seen.push(format!("{q}: {:?}", rows(db, q).await?));
    }
    let counters = format!("{:?}", rows(db, "MATCH ()-[e:E]->() RETURN e.c").await?);
    for actor in ["seed", "added"] {
        seen.push(format!("{actor}: {}", counters.matches(actor).count()));
    }
    Ok(seen.join("\n"))
}

/// Run `op`; `Ok(true)` when it was cut short by an injected failure.
async fn run(db: &Uni, op: Op) -> Result<bool> {
    let tx = db.session().tx().await?;
    match op {
        Op::Bulk { same_load } => {
            let mut bulk = tx.bulk_writer().batch_size(2).build()?;
            let mut failed = false;
            let mut vids = bulk.insert_vertices("P", vec![props(2), props(3)]).await;
            if let Err(e) = &vids {
                injected(e)?;
                failed = true;
                if same_load {
                    vids = bulk.insert_vertices("P", vec![props(2), props(3)]).await;
                }
            }
            if let Ok(v) = &vids {
                let edges = |k: i64| {
                    let edge = |a: Vid, b: Vid, k| EdgeData::new(a, b, props(k));
                    vec![edge(v[0], v[1], k), edge(v[1], v[0], k + 1)]
                };
                if let Err(e) = bulk.insert_edges("E", edges(1)).await {
                    injected(&e)?;
                    failed = true;
                }
            } else if !same_load {
                let next = bulk.insert_vertices("P", vec![props(9)]).await;
                anyhow::ensure!(refused(&next), "insert on a failed load: {next:?}");
            }
            let committed = bulk.commit().await;
            match &committed {
                _ if same_load => {
                    committed?;
                    // Applied, by the retry within the load.
                    return Ok(false);
                }
                Err(e) if failed => {
                    anyhow::ensure!(refused(&committed), "commit of a failed load: {e:?}");
                }
                Err(e) => {
                    injected(e)?;
                    failed = true;
                }
                Ok(_) => anyhow::ensure!(!failed, "a failed load was committed"),
            }
            Ok(failed)
        }
        Op::Append => {
            let mut appender = tx.appender("P").batch_size(2).build()?;
            let mut failed = false;
            for k in 2..5 {
                match appender.append(props(k)).await {
                    Ok(()) => {}
                    Err(UniError::BulkLoadFailed { .. }) if failed => {}
                    Err(e) => {
                        injected(&e.into())?;
                        failed = true;
                    }
                }
            }
            match appender.finish().await {
                Ok(_) => anyhow::ensure!(!failed, "a failed load was committed"),
                Err(UniError::BulkLoadFailed { .. }) => anyhow::ensure!(failed, "refused"),
                Err(e) => return Err(e.into()),
            }
            Ok(failed)
        }
        Op::SetEdge | Op::SetEdgePrepared | Op::Flush => {
            const SET: &str = "MATCH ()-[e:E {k: 0}]->() SET e.c = $c";
            let c = counter("added")?;
            let set = if matches!(op, Op::SetEdgePrepared) {
                let prepared = tx.prepare(SET).await?;
                prepared.execute(&[("c", c)]).await.map(|_| ())
            } else {
                tx.execute_with(SET).param("c", c).run().await.map(|_| ())
            };
            if let Err(e) = set {
                injected(&e.into())?;
                let committed = tx.commit().await;
                anyhow::ensure!(
                    matches!(committed, Err(UniError::TransactionRollbackOnly)),
                    "commit after a failed statement: {committed:?}"
                );
                return Ok(true);
            }
            if let Err(e) = tx.commit().await {
                injected(&e.into())?;
                return Ok(true);
            }
            if matches!(op, Op::Flush)
                && let Err(e) = db.flush().await
            {
                injected(&e.into())?;
                return Ok(true);
            }
            Ok(false)
        }
    }
}

fn injected(e: &anyhow::Error) -> Result<()> {
    anyhow::ensure!(
        format!("{e:#}").contains("injected"),
        "not the injected failure: {e:#}"
    );
    Ok(())
}

fn refused<T>(r: &Result<T>) -> bool {
    r.as_ref().is_err_and(|e| {
        matches!(
            e.downcast_ref(),
            Some(UniError::BulkLoadFailed { reason, .. }) if reason.contains("injected")
        )
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_that_failed_once_has_no_effect_and_can_be_retried() -> Result<()> {
    let mut wrong = Vec::new();
    for (op, failpoint, action) in CASES {
        let case = format!("{op:?} with {failpoint}={action}");
        let dir = tempfile::tempdir()?;
        let path = dir.path().to_str().expect("utf-8 path").to_string();
        let mut db = Uni::open(&path).build().await?;
        seed(&db).await?;
        let before = observe(&db).await?;

        // What one successful run leaves, on a database of its own.
        let want = {
            let twin = Uni::in_memory().build().await?;
            seed(&twin).await?;
            anyhow::ensure!(!run(&twin, *op).await?, "{case}: twin failed");
            observe(&twin).await?
        };

        fail::cfg(*failpoint, action).expect("a valid action");
        let failed = run(&db, *op).await;
        fail::remove(*failpoint);
        let retried_in_place = matches!(op, Op::Bulk { same_load: true });
        match failed {
            Err(e) => {
                wrong.push(format!("{case}: {e:#}"));
                continue;
            }
            Ok(failed) if failed == retried_in_place => {
                wrong.push(format!("{case}: the failpoint did not fail it"));
                continue;
            }
            Ok(_) => {}
        }
        if !retried_in_place {
            let after = observe(&db).await?;
            // The commit before a failed flush stands.
            let expected = if matches!(op, Op::Flush) {
                &want
            } else {
                &before
            };
            if &after != expected {
                wrong.push(format!(
                    "{case}: failed but changed\n{expected}\nto\n{after}"
                ));
            }
            match run(&db, *op).await {
                Ok(false) => {}
                other => wrong.push(format!("{case}: retry: {other:?}")),
            }
        }
        for stage in ["retried", "reopened"] {
            if stage == "reopened" {
                db.shutdown().await?;
                db = Uni::open(&path).build().await?;
            }
            let got = observe(&db).await?;
            if got != want {
                wrong.push(format!("{case}: {stage}\n{got}\nwant\n{want}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    Ok(())
}
