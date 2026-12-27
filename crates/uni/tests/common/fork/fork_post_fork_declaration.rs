// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A label or edge type primary declares after a fork was created, while the
//! fork already holds schemaless rows of it.
//!
//! Found by the fault-model state machine (`fault_model`, 46 hits in a
//! 112-run sweep): the fork's rows of the label vanished at its next open.
//! Schemaless vertex rows live only in the main table; primary's declaration
//! backfilled primary's label table, and the reopened fork, whose merged
//! schema now declared the label, read its own (unbranched, empty) label
//! table. Each test checks the fork's own write as well as the row it
//! inherited at the fork point, through a writable and a read-only reopen.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, UniConfig};

fn config() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        disable_fork_sweeper: true,
        ..Default::default()
    }
}

async fn open(path: &std::path::Path, read_only: bool) -> Result<Uni> {
    let b = Uni::open(path.to_string_lossy()).config(config());
    Ok(if read_only {
        b.read_only().build().await?
    } else {
        b.build().await?
    })
}

async fn ints(s: &uni_db::Session, q: &str) -> Result<Vec<i64>> {
    let r = s.query(q).await?;
    let mut v: Vec<i64> = r
        .rows()
        .iter()
        .map(|r| r.get::<i64>("n"))
        .collect::<Result<_, _>>()?;
    v.sort_unstable();
    Ok(v)
}

/// Seeds a schemaless `:C` row on primary, forks, writes a second `:C` row on
/// the fork, then declares `:C` on primary and shuts down.
async fn seed_label(path: &std::path::Path, flush_fork: bool) -> Result<()> {
    let db = open(path, false).await?;
    let s = db.session();
    s.run("CREATE (:C {n: 1})").await?;
    let fork = s.fork("f").await?;
    let tx = fork.tx().await?;
    tx.execute("CREATE (:C {n: 2})").await?;
    tx.commit().await?;
    if flush_fork {
        fork.flush().await?;
    }
    drop(fork);
    db.schema()
        .label("C")
        .property_nullable("n", DataType::Int64)
        .apply()
        .await?;
    db.shutdown().await?;
    Ok(())
}

async fn fork_label_rows(path: &std::path::Path, read_only: bool) -> Result<(Vec<i64>, Vec<i64>)> {
    let db = open(path, read_only).await?;
    let fork = db.session().fork("f").await?;
    let on_fork = ints(&fork, "MATCH (c:C) RETURN c.n AS n").await?;
    let on_primary = ints(&db.session(), "MATCH (c:C) RETURN c.n AS n").await?;
    drop(fork);
    db.shutdown().await?;
    Ok((on_fork, on_primary))
}

#[tokio::test]
async fn fork_keeps_schemaless_label_rows_after_primary_declares_it() -> Result<()> {
    for flush_fork in [false, true] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("db");
        seed_label(&path, flush_fork).await?;
        let (fork, primary) = fork_label_rows(&path, false).await?;
        assert_eq!(
            fork,
            vec![1, 2],
            "fork view after a writable reopen (flushed: {flush_fork})"
        );
        assert_eq!(primary, vec![1], "primary must not see the fork's row");
        // The backfill a writable open made is durable: a second open, and a
        // read-only one, see the same.
        assert_eq!(fork_label_rows(&path, false).await?.0, vec![1, 2]);
        assert_eq!(fork_label_rows(&path, true).await?.0, vec![1, 2]);
    }
    Ok(())
}

#[tokio::test]
async fn read_only_fork_view_keeps_schemaless_label_rows_before_any_writable_open() -> Result<()> {
    for flush_fork in [false, true] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("db");
        seed_label(&path, flush_fork).await?;
        let (fork, primary) = fork_label_rows(&path, true).await?;
        assert_eq!(
            fork,
            vec![1, 2],
            "read-only fork view (flushed: {flush_fork})"
        );
        assert_eq!(primary, vec![1]);
        // And the fork can still be written once opened writable.
        let db = open(&path, false).await?;
        let f = db.session().fork("f").await?;
        let tx = f.tx().await?;
        tx.execute("CREATE (:C {n: 3})").await?;
        tx.commit().await?;
        assert_eq!(
            ints(&f, "MATCH (c:C) RETURN c.n AS n").await?,
            vec![1, 2, 3]
        );
        drop(f);
        db.shutdown().await?;
    }
    Ok(())
}

/// The edge-type counterpart: schemaless edges already live in per-type
/// tables, which the fork branches at creation, so a later declaration on
/// primary must not hide them either.
#[tokio::test]
async fn fork_keeps_schemaless_edges_after_primary_declares_the_type() -> Result<()> {
    for read_only in [false, true] {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("db");
        {
            let db = open(&path, false).await?;
            db.schema()
                .label("N")
                .property("id", DataType::Int64)
                .apply()
                .await?;
            let s = db.session();
            s.run("CREATE (:N {id: 1})-[:R {n: 1}]->(:N {id: 2})")
                .await?;
            db.flush().await?;
            let fork = s.fork("f").await?;
            let tx = fork.tx().await?;
            tx.execute("MATCH (a:N {id: 1}), (b:N {id: 2}) CREATE (b)-[:R {n: 2}]->(a)")
                .await?;
            tx.commit().await?;
            drop(fork);
            db.schema()
                .edge_type("R", &["N"], &["N"])
                .property_nullable("n", DataType::Int64)
                .apply()
                .await?;
            db.shutdown().await?;
        }
        let db = open(&path, read_only).await?;
        let fork = db.session().fork("f").await?;
        assert_eq!(
            ints(&fork, "MATCH ()-[r:R]->() RETURN r.n AS n").await?,
            vec![1, 2],
            "fork edges (read-only: {read_only})"
        );
        assert_eq!(
            ints(&db.session(), "MATCH ()-[r:R]->() RETURN r.n AS n").await?,
            vec![1]
        );
        drop(fork);
        db.shutdown().await?;
    }
    Ok(())
}
