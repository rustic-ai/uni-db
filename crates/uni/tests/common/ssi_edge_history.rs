// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An open transaction reads the relationships of its snapshot, whatever
//! others commit and however storage reorganizes them meanwhile.
//!
//! The adjacency a transaction traverses is the live one, filtered by the
//! versions that created and deleted each edge. Those versions have to outlive
//! every step that moves an edge between layers: the flush that writes it, the
//! compaction that folds the overlay, the eviction and rebuild of a CSR and the
//! semantic compaction of the tables. Each case here runs one history of
//! commits against each kind of reorganization, and compares every way of
//! reading a relationship with the answer fixed when the transaction began.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(ssi_edge_history)'

// Rust guideline compliant

use std::time::Duration;

use anyhow::Result;
use uni_db::{DataType, Session, Transaction, Uni, UniConfig};

/// The graph every transaction here begins on: `1 -> 3 -> 4`, and a lone `2`.
///
/// Every query below is answered from that sentence alone. The last one, a
/// graph algorithm, takes declared relationship types only.
const READS: &[(&str, &str)] = &[
    ("MATCH (a:N)-[r:R]->(b:N) RETURN count(r) AS x", "2"),
    ("MATCH (:N)-[r]->() RETURN count(r) AS x", "2"),
    ("MATCH (a:N)-[r:R]-(b:N) RETURN count(r) AS x", "4"),
    ("MATCH (a:N {k: 1})-[:R]->(b) RETURN count(b) AS x", "1"),
    ("MATCH (b:N {k: 2})<-[:R]-(a) RETURN count(a) AS x", "0"),
    ("MATCH (b:N {k: 3})<-[:R]-(a) RETURN count(a) AS x", "1"),
    (
        "MATCH (a:N {k: 1})-[:R*1..3]->(b) RETURN count(b) AS x",
        "2",
    ),
    ("MATCH (a:N {k: 1})-[r:R]->(b) RETURN sum(r.w) AS x", "1"),
    (
        "MATCH (a:N {k: 1})-[:R]->(b)-[:R]->(c) RETURN count(c) AS x",
        "1",
    ),
    (
        "MATCH (a:N {k: 1}), (b:N {k: 4}) MATCH p = shortestPath((a)-[:R*]->(b)) \
         RETURN length(p) AS x",
        "2",
    ),
    (
        "MATCH (a:N {k: 1}), (b:N {k: 2}) OPTIONAL MATCH p = shortestPath((a)-[:R*]->(b)) \
         RETURN count(p) AS x",
        "0",
    ),
    (
        "MATCH (a:N) WHERE EXISTS { MATCH (a)-[:R]->(:N) } RETURN count(a) AS x",
        "2",
    ),
    ("MATCH (a:N) WHERE (a)-[:R]->() RETURN count(a) AS x", "2"),
    (
        "MATCH (a:N {k: 1}) RETURN COUNT { MATCH (a)-[:R]->(:N) } AS x",
        "1",
    ),
    (
        "MATCH (a:N {k: 1}) RETURN size([(a)-[:R]->(b) | b.k]) AS x",
        "1",
    ),
    (
        "MATCH (a:N {k: 1}) OPTIONAL MATCH (a)-[:R]->(b:N) RETURN count(b) AS x",
        "1",
    ),
    (
        "CALL uni.algo.wcc({nodeLabels: ['N'], edgeTypes: ['R']}, {}) \
         YIELD componentId RETURN count(DISTINCT componentId) AS x",
        "2",
    ),
];

/// What others commit after the transaction began.
const HISTORIES: &[(&str, &[&str])] = &[
    ("create", &[CREATE]),
    ("create, delete", &[CREATE, DELETE_NEW]),
    ("create, update, delete", &[CREATE, UPDATE_NEW, DELETE_NEW]),
    ("update", &[UPDATE_OLD]),
    ("update, delete", &[UPDATE_OLD, DELETE_OLD]),
    ("delete", &[DELETE_OLD]),
    ("detach delete", &["MATCH (n:N {k: 3}) DETACH DELETE n"]),
];

const CREATE: &str = "MATCH (a:N {k: 1}), (b:N {k: 2}) CREATE (a)-[:R {w: 1}]->(b)";
const UPDATE_NEW: &str = "MATCH (:N {k: 1})-[r:R]->(:N {k: 2}) SET r.w = 7";
const DELETE_NEW: &str = "MATCH (:N {k: 1})-[r:R]->(:N {k: 2}) DELETE r";
const UPDATE_OLD: &str = "MATCH (:N {k: 1})-[r:R]->(:N {k: 3}) SET r.w = 7";
const DELETE_OLD: &str = "MATCH (:N {k: 1})-[r:R]->(:N {k: 3}) DELETE r";

/// How the edges move between the tiers while the transaction is open.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Upkeep {
    /// Everything stays in memory.
    None,
    /// A flush, which folds the overlay, after every commit.
    FlushEach,
    /// One flush after the last commit.
    FlushOnce,
    /// A flush and a semantic compaction after every commit.
    VacuumEach,
}

const UPKEEP: [Upkeep; 4] = [
    Upkeep::None,
    Upkeep::FlushEach,
    Upkeep::FlushOnce,
    Upkeep::VacuumEach,
];

async fn write(session: &Session, statement: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(statement).await?;
    tx.commit().await?;
    Ok(())
}

/// Flushes `session`'s graph and lets the overlay compaction it starts finish.
///
/// The flush after waits for nothing, but a compaction still running makes it
/// skip its own; the pause only makes the case under test likelier.
async fn flush(session: &Session) -> Result<()> {
    session.flush().await?;
    tokio::time::sleep(Duration::from_millis(30)).await;
    Ok(())
}

async fn read(tx: &Transaction, query: &str) -> Result<String> {
    let rows = tx.query(query).await?;
    let values: Vec<String> = rows
        .rows()
        .iter()
        .map(|row| row.values()[0].to_string())
        .collect();
    Ok(values.join(","))
}

/// The database: an overlay compaction after every flush, and `R` declared
/// or left schemaless.
async fn database(declared: bool) -> Result<Uni> {
    let mut config = UniConfig::default();
    config.compaction.frozen_segments_compact_threshold = 1;
    let db = Uni::in_memory().config(config).build().await?;
    let schema = db.schema().label("N").property("k", DataType::Int64);
    if declared {
        schema
            .edge_type("R", &["N"], &["N"])
            .property_nullable("w", DataType::Int64)
            .apply()
            .await?;
    } else {
        schema.apply().await?;
    }
    Ok(db)
}

/// Runs one history against one upkeep, and lists the reads that differ.
///
/// `session` writes, and `reader` holds the open transaction: a session has
/// one at a time. `warm` reads everything before the first commit, so the adjacency is
/// cached; without it the transaction's first read comes after the last one.
async fn run(
    reader: &Session,
    session: &Session,
    reads: &[(&str, &str)],
    base_flushed: bool,
    warm: bool,
    history: &[&str],
    upkeep: Upkeep,
) -> Result<Vec<String>> {
    write(
        session,
        "CREATE (:N {k: 1})-[:R {w: 1}]->(:N {k: 3})-[:R {w: 1}]->(:N {k: 4}), (:N {k: 2})",
    )
    .await?;
    if base_flushed {
        flush(session).await?;
    }
    let reader = reader.tx().await?;
    if warm {
        for (query, want) in reads {
            assert_eq!(read(&reader, query).await?, *want, "at begin: {query}");
        }
    }
    for statement in history {
        write(session, statement).await?;
        match upkeep {
            Upkeep::FlushEach => flush(session).await?,
            Upkeep::VacuumEach => {
                flush(session).await?;
                write(session, "VACUUM").await?;
            }
            Upkeep::None | Upkeep::FlushOnce => {}
        }
    }
    if upkeep == Upkeep::FlushOnce {
        flush(session).await?;
    }
    let mut wrong = Vec::new();
    for (query, want) in reads {
        let got = read(&reader, query).await?;
        if got != *want {
            wrong.push(format!("{query}\n      got {got}, want {want}"));
        }
    }
    reader.rollback();
    Ok(wrong)
}

async fn matrix(declared: bool, forked: bool) -> Result<()> {
    let reads = &READS[..READS.len() - usize::from(!declared)];
    let mut wrong = Vec::new();
    for (name, history) in HISTORIES {
        for upkeep in UPKEEP {
            for base_flushed in [false, true] {
                for warm in [false, true] {
                    let db = database(declared).await?;
                    let (reader, session) = if forked {
                        // The fork inherits a flushed relationship type.
                        write(&db.session(), "CREATE (:Z)-[:Q]->(:Z)").await?;
                        (db.session().fork("f").await?, db.session().fork("f").await?)
                    } else {
                        (db.session(), db.session())
                    };
                    let case =
                        format!("{name}; {upkeep:?}; base flushed {base_flushed}; warm {warm}");
                    for w in run(
                        &reader,
                        &session,
                        reads,
                        base_flushed,
                        warm,
                        history,
                        upkeep,
                    )
                    .await
                    .map_err(|e| anyhow::anyhow!("{case}: {e:#}"))?
                    {
                        wrong.push(format!("{case}\n   {w}"));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_type_reads_as_of_the_snapshot() -> Result<()> {
    matrix(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schemaless_type_reads_as_of_the_snapshot() -> Result<()> {
    matrix(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transaction_on_a_fork_reads_as_of_the_snapshot() -> Result<()> {
    matrix(true, true).await
}
