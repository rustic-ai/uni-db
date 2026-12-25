// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A statement runs the same way whichever entry point it came through.
//!
//! Each route planned and ran statements on its own, and each lost another
//! part: `Transaction::apply` and the Cypher commands of a Locy program read
//! rows committed after the transaction's snapshot and ran without the
//! program's limits, `tx.locy` did not know its session's rules, a cursor read
//! the clock when it was first polled, and a session program refused `SHOW`
//! and `EXPLAIN`.

// Rust guideline compliant

use std::time::Duration;

use anyhow::{Result, anyhow};
use uni_db::{Transaction, Uni, UniError, Value};
use uni_locy::DerivedFactSet;

const COPY: &str = "MATCH (a:A) CREATE (:Copy {k: a.k})";
const COPIES: &str = "MATCH (c:Copy) RETURN count(c)";
const COUNT_A: &str = "MATCH (a:A) RETURN count(a)";
const RULE: &str = "CREATE RULE r AS MATCH (a:A) YIELD KEY a.k AS k";
const USE_RULE: &str = "QUERY r RETURN k";

async fn write(db: &Uni, cypher: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(cypher).await?;
    tx.commit().await?;
    Ok(())
}

async fn scalar(tx: &Transaction, cypher: &str) -> Result<Value> {
    Ok(tx.query(cypher).await?.rows()[0].values()[0].clone())
}

/// What a session program that runs [`COPY`] leaves to apply.
async fn derived_copy(db: &Uni) -> Result<DerivedFactSet> {
    let result = db.session().locy(COPY).await?.into_inner();
    result
        .derived_fact_set
        .ok_or_else(|| anyhow!("the program derived nothing to apply"))
}

/// A transaction that has read one `A`, after which another session committed a
/// second one the transaction must not see.
async fn pinned_tx(db: &Uni) -> Result<Transaction> {
    let tx = db.session().tx().await?;
    assert_eq!(scalar(&tx, COUNT_A).await?, Value::Int(1));
    write(db, "CREATE (:A {k: 2})").await?;
    assert_eq!(scalar(&tx, COUNT_A).await?, Value::Int(1), "precondition");
    Ok(tx)
}

/// Every route of a transaction reads its snapshot, `COPY` through each.
#[tokio::test]
async fn every_route_of_a_transaction_reads_its_snapshot() -> Result<()> {
    let routes = [
        "execute",
        "query",
        "execute_with",
        "query_with",
        "profile",
        "cursor",
        "prepare",
        "locy",
        "locy_with",
        "prepare_locy",
        "locy, after a write",
        "apply",
    ];
    let mut wrong = Vec::new();
    for route in routes {
        let db = Uni::in_memory().build().await?;
        write(&db, "CREATE (:A {k: 1})").await?;
        let derived = derived_copy(&db).await?;
        let tx = pinned_tx(&db).await?;
        match route {
            "execute" => drop(tx.execute(COPY).await?),
            "query" => drop(tx.query(COPY).await?),
            "execute_with" => drop(tx.execute_with(COPY).run().await?),
            "query_with" => drop(tx.query_with(COPY).fetch_all().await?),
            "profile" => drop(tx.query_with(COPY).profile().await?),
            "cursor" => {
                let cursor = tx.query_with(COPY).cursor().await?;
                drop(cursor.collect_remaining().await?);
            }
            "prepare" => drop(tx.prepare(COPY).await?.execute(&[]).await?),
            "locy" => drop(tx.locy(COPY).await?),
            "locy_with" => drop(tx.locy_with(COPY).run().await?),
            "prepare_locy" => drop(tx.prepare_locy(COPY).await?.execute(&[]).await?),
            "locy, after a write" => {
                let program = format!("CREATE (:Other)\n{RULE}\n{COPY}");
                drop(tx.locy(&program).await?);
            }
            _ => drop(tx.apply_with(derived).allow_stale().run().await?),
        }
        let copies = scalar(&tx, COPIES).await?;
        if copies != Value::Int(1) {
            wrong.push(format!("{route}: {copies:?} copies"));
        }
        tx.rollback();
    }
    assert!(wrong.is_empty(), "want one copy\n{}", wrong.join("\n"));
    Ok(())
}

/// A transaction's programs use the rules of its session and its own, however
/// they are run.
#[tokio::test]
async fn a_transactions_programs_use_its_rules() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(&db, "CREATE (:A {k: 1})").await?;
    let mut wrong = Vec::new();
    for registered_on in ["session", "transaction"] {
        let session = db.session();
        if registered_on == "session" {
            session.rules().register(RULE).await?;
        }
        let tx = session.tx().await?;
        if registered_on == "transaction" {
            tx.rules().register(RULE).await?;
        }
        let prepared = tx.prepare_locy(USE_RULE).await?;
        for (route, result) in [
            ("prepare_locy", prepared.execute(&[]).await),
            ("locy", tx.locy(USE_RULE).await),
            ("locy_with", tx.locy_with(USE_RULE).run().await),
        ] {
            let rows = result.map(|r| r.rows().map(Vec::len));
            if !matches!(rows, Ok(Some(1))) {
                wrong.push(format!("rule of the {registered_on}, {route}: {rows:?}"));
            }
        }
        tx.rollback();
    }
    assert!(wrong.is_empty(), "want one row\n{}", wrong.join("\n"));
    Ok(())
}

/// A Cypher command is held to the memory limit of its program.
#[tokio::test]
async fn a_command_is_held_to_the_limits_of_its_program() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    // After a write, so the command runs as a statement of its own. The rule
    // keeps the clauses around it from being one statement.
    let program = format!("CREATE (:A {{k: 1}})\n{RULE}\nUNWIND range(1, 20000) AS i RETURN i");
    let session = db.session();
    session.locy_with(&program).run().await?;
    let limited = session
        .locy_with(&program)
        .max_memory(64 * 1024)
        .run()
        .await;
    assert!(
        matches!(limited, Err(UniError::MemoryLimitExceeded { .. })),
        "{:?}",
        limited.err()
    );
    Ok(())
}

/// A statement started when it was made, not when its cursor is first read.
#[tokio::test]
async fn a_cursor_has_the_clock_of_its_statement() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let query = "UNWIND range(1, 3) AS i RETURN datetime().epochMillis AS t, i";
    let cursor = session.query_with(query).cursor().await?;
    let opened = chrono::Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let rows = cursor.collect_remaining().await?;
    assert_eq!(rows.len(), 3);
    for row in &rows {
        let read: i64 = row.get("t")?;
        assert!(read <= opened, "{read} is after {opened}");
    }
    Ok(())
}

/// `SHOW` and `EXPLAIN` run in a program as they do on their own, and leave
/// nothing to apply.
#[tokio::test]
async fn a_session_program_shows_and_explains() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(&db, "CREATE (:A {k: 1})").await?;
    let session = db.session();
    for command in ["SHOW DATABASE", "EXPLAIN MATCH (a:A) RETURN a.k AS k"] {
        let alone = session.query(command).await?;
        assert!(!alone.is_empty(), "precondition: {command}");
        let program = session.locy(command).await?.into_inner();
        assert_eq!(program.rows().map(Vec::len), Some(alone.len()), "{command}");
        assert!(
            program
                .derived_fact_set
                .is_none_or(|derived| derived.mutation_queries.is_empty()),
            "{command} changes nothing"
        );
    }
    Ok(())
}
