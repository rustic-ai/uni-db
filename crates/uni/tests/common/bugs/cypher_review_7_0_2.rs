// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Statements that failed inside, lost rows or took what they could not mean.
//!
//! Each group says what the release before answered.

// Rust guideline compliant

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectStorePath;
use tokio::sync::mpsc;
use uni_common::core::id::{Eid, Vid};
use uni_common::{TemporalValue, UniError};
use uni_db::api::bulk::EdgeData;
use uni_db::{DataType, Session, Uni, UniConfig, Value};
use uni_plugin::traits::background::{
    BackgroundJobProvider, ConcurrencyLimit, JobContext, JobDefinition, JobOutcome, RetryPolicy,
    Schedule,
};
use uni_plugin::{Capability, CapabilitySet, FnError, PluginId, PluginRegistrar, QName};
use uni_store::runtime::wal::{Mutation, WriteAheadLog};

/// Runs `statement` in a transaction of its own; its rows as text, sorted.
async fn run(db: &Uni, statement: &str) -> uni_common::Result<Vec<String>> {
    let tx = db.session().tx().await?;
    let mut rows: Vec<String> = tx
        .query(statement)
        .await?
        .rows()
        .iter()
        .map(|row| format!("{:?}", row.values()))
        .collect();
    rows.sort();
    tx.commit().await?;
    Ok(rows)
}

/// [`run`], for a statement that has to succeed.
async fn ok(db: &Uni, statement: &str) -> Result<Vec<String>> {
    run(db, statement)
        .await
        .with_context(|| statement.to_owned())
}

/// The rows a session reads, as text, sorted.
async fn read(session: &Session, statement: &str) -> Result<Vec<String>> {
    let result = session
        .query(statement)
        .await
        .with_context(|| statement.to_owned())?;
    let mut rows: Vec<String> = result
        .rows()
        .iter()
        .map(|row| format!("{:?}", row.values()))
        .collect();
    rows.sort();
    Ok(rows)
}

/// Runs each statement in a new database that `setup` filled and compares.
async fn expect_each(setup: &[&str], cases: &[(&str, &[&str])]) -> Result<()> {
    let mut wrong = Vec::new();
    for (statement, want) in cases {
        let db = Uni::in_memory().build().await?;
        for s in setup {
            ok(&db, s).await?;
        }
        match run(&db, statement).await {
            Ok(got) if got == *want => {}
            other => wrong.push(format!("{statement}: {other:?}, not {want:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

fn no_background() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        ..Default::default()
    }
}

// ---------------------------------------------------------------------------
// Properties named like a part of a date
// ---------------------------------------------------------------------------

const DATE_PARTS: [&str; 34] = [
    "year",
    "month",
    "day",
    "hour",
    "minute",
    "second",
    "quarter",
    "week",
    "weekYear",
    "ordinalDay",
    "dayOfWeek",
    "weekDay",
    "dayOfQuarter",
    "millisecond",
    "microsecond",
    "nanosecond",
    "timezone",
    "offset",
    "offsetMinutes",
    "offsetSeconds",
    "epochSeconds",
    "epochMillis",
    "years",
    "quarters",
    "months",
    "weeks",
    "days",
    "hours",
    "minutes",
    "seconds",
    "milliseconds",
    "microseconds",
    "nanoseconds",
    "monthsOfYear",
];

/// Was `_temporal_property(): Cannot access temporal property 'year' on
/// non-temporal value` for a node or relationship the statement wrote or took
/// out of a list, and `_duration_property(): duration must be a string or
/// temporal duration` for a computed one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_property_named_like_a_date_part_is_read() -> Result<()> {
    let forms = [
        "CREATE (p:P {$: 7}) RETURN p.$ AS v",
        "MERGE (p:P {$: 7}) RETURN p.$ AS v",
        "MERGE (p:P {i: 1}) ON CREATE SET p.$ = 7 RETURN p.$ AS v",
        "CREATE (:A)-[p:R {$: 7}]->(:B) RETURN p.$ AS v",
        "MERGE (a:A {i: 1}) MERGE (a)-[p:R {$: 7}]->(a) RETURN p.$ AS v",
        "CREATE (p:P {$: 7}) WITH p AS q RETURN q.$ AS v",
        "CREATE (p:P {$: 7}) WITH p {.$} AS m RETURN m.$ AS v",
        "CREATE (p:P {$: 7}) RETURN p['$'] AS v",
        "CREATE (p:P {$: 7}) WITH collect(p) AS ps RETURN ps[0].$ AS v",
        "CREATE (p:P {$: 7}) WITH collect(p) AS ps RETURN head([x IN ps | x.$]) AS v",
        "CREATE (p:P {$: 7}) WITH collect(p) AS ps RETURN head(ps).$ AS v",
        "CREATE (p:P {$: 7}) RETURN properties(p).$ AS v",
        "CREATE (p:P {$: 7}) RETURN coalesce(p).$ AS v",
        "CREATE (p:P {$: 7}) CALL { WITH p RETURN p AS q } RETURN q.$ AS v",
        "RETURN {$: 7}.$ AS v",
    ];
    let mut wrong = Vec::new();
    let db = Uni::in_memory().build().await?;
    for name in DATE_PARTS {
        for form in forms {
            let statement = form.replace('$', name);
            // Not kept, so that `MERGE` creates every time.
            let tx = db.session().tx().await?;
            let got = tx.query(&statement).await.map(|r| {
                r.rows()
                    .iter()
                    .map(|row| row.values().to_vec())
                    .collect::<Vec<_>>()
            });
            tx.rollback();
            match got {
                Ok(rows) if rows == [vec![Value::Int(7)]] => {}
                other => wrong.push(format!("{statement}: {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The parts of a date and of a duration are read as before.
#[tokio::test]
async fn the_parts_of_a_date_are_still_read() -> Result<()> {
    expect_each(
        &[],
        &[
            ("RETURN date('2020-03-02').year AS v", &["[Int(2020)]"]),
            (
                "WITH date('2020-03-02') AS d RETURN d.month AS v",
                &["[Int(3)]"],
            ),
            (
                "CREATE (p:P {at: date('2020-03-02')}) RETURN p.at.month AS v",
                &["[Int(3)]"],
            ),
            ("RETURN duration('P3D').days AS v", &["[Int(3)]"]),
            (
                "RETURN (duration('P1D') + duration('P2D')).days AS v",
                &["[Int(3)]"],
            ),
        ],
    )
    .await
}

// ---------------------------------------------------------------------------
// A number is not a date
// ---------------------------------------------------------------------------

fn date(days_since_epoch: i32) -> Value {
    Value::Temporal(TemporalValue::Date { days_since_epoch })
}

/// `T` and the type `R`, each with a date `day` and a list of dates `days`.
async fn declare_dates(db: &Uni) -> Result<()> {
    let days = || DataType::List(Box::new(DataType::Date));
    db.schema()
        .label("T")
        .property_nullable("k", DataType::Int64)
        .property_nullable("day", DataType::Date)
        .property_nullable("days", days())
        .property_nullable("at", DataType::Timestamp)
        .done()
        .edge_type("R", &["T"], &["T"])
        .property_nullable("day", DataType::Date)
        .property_nullable("days", days())
        .done()
        .apply()
        .await?;
    Ok(())
}

/// Every statement stored 2020 as 1975-07-14, the day 2020 after 1970-01-01.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_statement_refuses_a_number_for_a_date() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    declare_dates(&db).await?;
    ok(&db, "CREATE (a:T {k: 1})-[:R]->(a)").await?;
    let mut wrong = Vec::new();
    for value in ["day: 2020", "days: [2020]"] {
        let set = value.replacen(':', " =", 1);
        for statement in [
            format!("CREATE (:T {{{value}}})"),
            format!("MERGE (:T {{{value}}})"),
            format!("MERGE (t:T {{k: 9}}) ON CREATE SET t.{set}"),
            format!("MERGE (t:T {{k: 1}}) ON MATCH SET t.{set}"),
            format!("MATCH (t:T) SET t.{set}"),
            format!("MATCH (t:T) SET t += {{{value}}}"),
            format!("MATCH (t:T) SET t = {{{value}}}"),
            format!("MATCH (t:T) FOREACH (i IN [1] | SET t.{set})"),
            format!("MATCH ()-[t:R]->() SET t.{set}"),
            format!("MATCH (t:T) CREATE (t)-[:R {{{value}}}]->(t)"),
        ] {
            match run(&db, &statement).await {
                Err(UniError::Type { .. }) => {}
                other => wrong.push(format!("{statement}: {other:?}")),
            }
        }
    }
    let stored = read(&db.session(), "MATCH (t:T) RETURN t.day, t.days").await?;
    assert_eq!(stored, ["[Null, Null]"]);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The routes without a statement took the number too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bulk_load_refuses_a_number_for_a_date() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    declare_dates(&db).await?;
    let typed = |e: anyhow::Error| e.downcast().unwrap_or_else(UniError::Internal);
    // A bulk writer looks up the ends of an edge among the committed nodes.
    let tx = db.session().tx().await?;
    let ends = tx.bulk_insert_vertices("T", vec![HashMap::new()]).await?;
    tx.commit().await?;
    let mut wrong = Vec::new();
    for (name, value, taken) in [
        ("day", Value::Int(2020), false),
        ("days", Value::List(vec![Value::Int(2020)]), false),
        ("day", date(2020), true),
        ("days", Value::List(vec![date(2020)]), true),
        // Nanoseconds since 1970, the stored form of the type.
        ("at", Value::Int(2020), true),
    ] {
        let props = || HashMap::from([(name.to_owned(), value.clone())]);
        for route in ["batch", "bulk", "appender", "batch of edges", "bulk edges"] {
            let edges = route.ends_with("edges");
            if edges && name == "at" {
                continue;
            }
            let ends: &[_] = if edges { &ends } else { &[] };
            let tx = db.session().tx().await?;
            let outcome: uni_common::Result<()> = match route {
                "batch" => tx.bulk_insert_vertices("T", vec![props()]).await.map(drop),
                "batch of edges" => tx
                    .bulk_insert_edges("R", vec![(ends[0], ends[0], props())])
                    .await
                    .map(drop),
                "bulk" => {
                    let mut bulk = tx.bulk_writer().build()?;
                    let done = bulk.insert_vertices("T", vec![props()]).await.map(drop);
                    bulk.abort().await?;
                    done.map_err(typed)
                }
                "bulk edges" => {
                    let mut bulk = tx.bulk_writer().build()?;
                    let edge = EdgeData::new(ends[0], ends[0], props());
                    let done = bulk.insert_edges("R", vec![edge]).await.map(drop);
                    bulk.abort().await?;
                    done.map_err(typed)
                }
                _ => {
                    let mut appender = tx.appender("T").batch_size(1).build()?;
                    let done = appender.append(props()).await.map(drop);
                    appender.abort().await?;
                    done.map_err(|e| typed(e.into()))
                }
            };
            tx.rollback();
            let right = match &outcome {
                Ok(()) => taken,
                Err(UniError::Type { .. }) => !taken,
                Err(_) => false,
            };
            if !right {
                wrong.push(format!("{route} {name} = {value:?}: {outcome:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A file with a column of dates loads, one with a column of numbers does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_of_numbers_is_refused_for_a_date() -> Result<()> {
    let files = tempfile::tempdir()?;
    let source = Uni::in_memory().build().await?;
    ok(&source, "CREATE LABEL D (k INT, day DATE)").await?;
    ok(&source, "CREATE LABEL N (k INT, day INT)").await?;
    ok(&source, "CREATE (:D {k: 1, day: date('1975-07-14')})").await?;
    ok(&source, "CREATE (:N {k: 1, day: 2020})").await?;
    for (label, format) in [("D", "csv"), ("D", "parquet"), ("N", "parquet")] {
        let file = files.path().join(format!("{label}.{format}"));
        ok(
            &source,
            &format!("COPY {label} TO '{}'", crate::paths::slashed(&file)),
        )
        .await?;
        let db = Uni::in_memory().build().await?;
        declare_dates(&db).await?;
        let outcome = run(
            &db,
            &format!("COPY T FROM '{}'", crate::paths::slashed(&file)),
        )
        .await;
        if label == "N" {
            assert!(matches!(outcome, Err(UniError::Type { .. })), "{outcome:?}");
        } else {
            outcome.with_context(|| format!("{label} {format}"))?;
            let got = read(&db.session(), "MATCH (t:T) RETURN t.day").await?;
            assert_eq!(got, [format!("{:?}", [date(2020)])], "{label} {format}");
        }
    }
    Ok(())
}

/// A log an earlier release wrote holds numbers for dates. They are the dates
/// they were, in memory, in storage and after another open.
#[tokio::test]
async fn a_log_with_numbers_for_dates_is_replayed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().context("a path of UTF-8")?.to_owned();
    let (end, edge_type) = {
        let db = Uni::open(&path).config(no_background()).build().await?;
        declare_dates(&db).await?;
        ok(&db, "CREATE (:T {k: 1})").await?;
        db.flush().await?;
        let r = db.session().query("MATCH (t:T) RETURN id(t) AS v").await?;
        let end = r.rows()[0].get::<i64>("v")? as u64;
        let edge_type = db.schema_manager().schema().edge_type_id_by_name("R");
        db.shutdown().await?;
        (end, edge_type.context("R is declared")?)
    };
    let props = || {
        HashMap::from([
            ("day".to_owned(), Value::Int(2020)),
            ("days".to_owned(), Value::List(vec![Value::Int(2020)])),
        ])
    };
    let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
    let wal = WriteAheadLog::new(store, ObjectStorePath::from("wal"));
    wal.initialize().await?;
    wal.ensure_lsn_above(1_000)?;
    wal.append(Mutation::InsertVertex {
        vid: Vid::new(10_000),
        properties: props(),
        labels: vec!["T".to_owned()],
        created_at: None,
        updated_at: None,
    })?;
    wal.append(Mutation::InsertEdge {
        src_vid: Vid::new(end),
        dst_vid: Vid::new(end),
        edge_type,
        eid: Eid::new(10_000),
        version: 1_000_000,
        properties: props(),
        edge_type_name: Some("R".to_owned()),
        created_at: None,
        updated_at: None,
    })?;
    wal.flush().await?;
    drop(wal);

    let want = [format!("{:?}", [date(2020), Value::List(vec![date(2020)])])];
    for stage in ["replayed", "flushed", "reopened"] {
        let db = Uni::open(&path).config(no_background()).build().await?;
        if stage == "flushed" {
            db.flush().await?;
        }
        for pattern in ["(x:T)", "()-[x:R]->()"] {
            let got = read(
                &db.session(),
                &format!("MATCH {pattern} WHERE x.day IS NOT NULL RETURN x.day, x.days"),
            )
            .await?;
            assert_eq!(got, want, "{stage} {pattern}");
        }
        db.shutdown().await?;
    }
    Ok(())
}

/// A fork may hold a number under a name that primary later declares a date.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fork_with_numbers_for_a_later_date_still_opens() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().context("a path of UTF-8")?.to_owned();
    {
        let db = Uni::open(&path).config(no_background()).build().await?;
        ok(&db, "CREATE (:Plain {a: 1})").await?;
        db.flush().await?;
        let fork = db.session().fork("f").await?;
        let tx = fork.tx().await?;
        tx.execute("CREATE (:Later {k: 1, day: 2020})").await?;
        tx.commit().await?;
        fork.flush().await?;
        drop(fork);
        db.schema()
            .label("Later")
            .property_nullable("k", DataType::Int64)
            .property_nullable("day", DataType::Date)
            .done()
            .apply()
            .await?;
        db.shutdown().await?;
    }
    let db = Uni::open(&path).config(no_background()).build().await?;
    let fork = db.session().fork("f").await?;
    let got = read(&fork, "MATCH (n:Later) RETURN n.day").await?;
    assert_eq!(got, [format!("{:?}", [date(2020)])]);
    Ok(())
}

// ---------------------------------------------------------------------------
// Comments
// ---------------------------------------------------------------------------

/// A column was called `d.a IS NULL   // why`, and the parts of a `UNION`
/// with a comment in one of them had different columns.
#[tokio::test]
async fn a_comment_is_no_part_of_a_column_name() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    ok(&db, "CREATE (:D {a: 1, b: 2})").await?;
    for (statement, want) in [
        ("MATCH (d:D) RETURN d.a IS NULL   // why", "d.a IS NULL"),
        ("MATCH (d:D) RETURN d.a /* x */ + d.b", "d.a + d.b"),
        ("MATCH (d:D) RETURN d.a // one\n, d.b", "d.a|d.b"),
        ("MATCH (d:D) RETURN count(*) // all", "count(*)"),
        ("MATCH (d:D) WITH d /* x */ RETURN d.a", "d.a"),
        ("RETURN '// no' // yes", "'// no'"),
        ("RETURN 1 // x\n UNION RETURN 1", "1"),
        ("CALL { RETURN 1 AS x } RETURN x /* y */", "x"),
    ] {
        let result = db
            .session()
            .query(statement)
            .await
            .with_context(|| statement.to_owned())?;
        assert_eq!(result.columns().join("|"), want, "{statement}");
        assert_eq!(result.rows().len(), 1, "{statement}");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// How a query ends
// ---------------------------------------------------------------------------

/// `MATCH (d:D)` alone was `cannot name the result columns .. This is a planner
/// bug`, or no rows in an empty database; `UNWIND` and `WITH` returned rows;
/// `CALL { MATCH (d:D) } RETURN 1` one row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_that_ends_with_a_reading_clause_is_refused() -> Result<()> {
    let mut wrong = Vec::new();
    for filled in [false, true] {
        let db = Uni::in_memory().build().await?;
        if filled {
            ok(&db, "CREATE (:D {a: 1})-[:R]->(:E)").await?;
        }
        for (statement, last) in [
            ("MATCH (d:D)", "MATCH"),
            ("MATCH (d:D) WHERE d.a = 1", "MATCH"),
            ("MATCH p = (d:D)-[*]->(e)", "MATCH"),
            ("MATCH (d:D) OPTIONAL MATCH (e:E)", "OPTIONAL MATCH"),
            ("UNWIND [1, 2] AS x", "UNWIND"),
            ("MATCH (d:D) WITH d", "WITH"),
            ("MATCH (d:D) UNION MATCH (d:E)", "MATCH"),
            ("RETURN 1 AS d UNION MATCH (d:E)", "MATCH"),
            ("CALL { MATCH (d:D) } RETURN 1 AS x", "MATCH"),
            (
                "MATCH (d:D) CALL { WITH d UNWIND [1] AS x } RETURN d",
                "UNWIND",
            ),
            ("EXPLAIN MATCH (d:D)", "MATCH"),
            ("CREATE (d:D) MATCH (e:D)", "MATCH"),
            ("MATCH (d:D) SET d.a = 1 WITH d", "WITH"),
        ] {
            let session = db.session();
            for (route, outcome) in [
                ("query", session.query(statement).await.map(drop)),
                ("prepare", session.prepare(statement).await.map(drop)),
                ("transaction", run(&db, statement).await.map(drop)),
            ] {
                // A session refuses a write before it is planned.
                if route != "transaction"
                    && (statement.contains("SET") || statement.contains("CREATE"))
                {
                    continue;
                }
                let named = format!("InvalidClauseComposition - A query cannot end with {last}:");
                match outcome {
                    Err(e @ UniError::Parse { .. }) if e.to_string().contains(&named) => {}
                    other => wrong.push(format!("{route} {statement}: {other:?}")),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// What ended a query before still does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_may_end_with_a_write_or_a_call() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    ok(&db, "CREATE (:D {a: 1})").await?;
    for statement in [
        "MATCH (d:D) SET d.b = 1",
        "MATCH (d:D) REMOVE d.b",
        "MATCH (d:D) FOREACH (i IN [1] | SET d.b = i)",
        "MERGE (:D {a: 1})",
        "CREATE (d:D) WITH d MATCH (e:D) SET e.b = 2",
        "CALL uni.schema.labels()",
        "MATCH (d:D) CALL { WITH d SET d.c = 1 }",
        "CALL { CREATE (:F) }",
        "MATCH (d:F) DETACH DELETE d",
    ] {
        ok(&db, statement).await?;
    }
    let got = read(
        &db.session(),
        "MATCH (d:D) WHERE EXISTS { MATCH (d) WHERE d.a = 1 } RETURN d.c",
    )
    .await?;
    assert_eq!(got, ["[Int(1)]"]);
    Ok(())
}

/// `MATCH (a) RETURN a.i AS x MATCH (b) RETURN b.i AS y` ran, as a product.
#[tokio::test]
async fn no_clause_follows_return() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    ok(&db, "CREATE (:A {i: 1})").await?;
    for (statement, clause) in [
        (
            "MATCH (a) RETURN a.i AS x MATCH (b) RETURN b.i AS y",
            "MATCH",
        ),
        (
            "RETURN 1 AS x UNION RETURN 2 AS x UNWIND [1] AS y RETURN y",
            "UNWIND",
        ),
        ("CALL { RETURN 1 AS x WITH x RETURN x } RETURN x", "WITH"),
        (
            "RETURN EXISTS { MATCH (a) RETURN a MATCH (b) } AS x",
            "MATCH",
        ),
        (
            "RETURN COUNT { MATCH (a) RETURN a MATCH (b) RETURN b } AS x",
            "MATCH",
        ),
        (
            "RETURN COLLECT { RETURN 1 AS x RETURN 2 AS x } AS x",
            "RETURN",
        ),
    ] {
        let error = db.session().query(statement).await.map(drop);
        let named = format!("InvalidClauseComposition - {clause} cannot follow RETURN");
        assert!(
            matches!(&error, Err(e @ UniError::Parse { .. }) if e.to_string().contains(&named)),
            "{statement}: {error:?}"
        );
    }
    let got = read(
        &db.session(),
        "MATCH (a) RETURN a.i AS x ORDER BY x SKIP 0 LIMIT 1",
    )
    .await?;
    assert_eq!(got, ["[Int(1)]"]);
    Ok(())
}

/// Changes the body of the only declaration of the store at `path`.
fn change_body(path: &Path, body: &str) -> Result<()> {
    let file = path.join("_system/declared_plugins.json");
    let mut stored: serde_json::Value = serde_json::from_slice(&std::fs::read(&file)?)?;
    let declaration = stored
        .as_array_mut()
        .and_then(|all| all.first_mut())
        .context("a declaration")?;
    declaration["body"] = body.into();
    std::fs::write(file, serde_json::to_vec_pretty(&stored)?)?;
    Ok(())
}

/// A stored procedure that an earlier release accepted with a clause behind
/// `RETURN`: the store opens, and a call says what is wrong with the body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_with_a_procedure_that_no_longer_parses_opens() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().context("a path of UTF-8")?.to_owned();
    let call = "CALL t.all() YIELD row_json RETURN count(*) AS n";
    {
        let db = Uni::open(&path).build().await?;
        ok(&db, "CREATE (:A {i: 1})").await?;
        ok(
            &db,
            "CALL uni.plugin.declareProcedure('t.all', 'MATCH (a:A) RETURN a.i AS x', \
             'READ', '[]', '[]')",
        )
        .await?;
        assert_eq!(read(&db.session(), call).await?, ["[Int(1)]"], "premise");
        db.shutdown().await?;
    }
    change_body(
        dir.path(),
        "MATCH (a:A) RETURN a.i AS x MATCH (b:A) RETURN b.i AS y",
    )?;
    let db = Uni::open(&path).build().await?;
    assert_eq!(
        read(&db.session(), "MATCH (a:A) RETURN a.i").await?,
        ["[Int(1)]"]
    );
    let error = db
        .session()
        .query(call)
        .await
        .err()
        .ok_or_else(|| anyhow!("the call ran"))?
        .to_string();
    assert!(error.contains("MATCH cannot follow RETURN"), "{error}");
    db.shutdown().await?;
    Ok(())
}

/// Sends each line that a runtime's threads log to a test.
#[derive(Clone)]
struct LogLines(mpsc::UnboundedSender<String>);

impl std::io::Write for LogLines {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        // A test that has seen enough no longer listens.
        let _ = self.0.send(String::from_utf8_lossy(bytes).into_owned());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A runtime whose threads, the blocking ones included, log to the receiver.
///
/// The capture belongs to the threads, so tests beside this one keep theirs.
fn logging_runtime() -> Result<(tokio::runtime::Runtime, mpsc::UnboundedReceiver<String>)> {
    let (sender, lines) = mpsc::unbounded_channel();
    let sink = LogLines(sender);
    let log = tracing::Dispatch::new(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || sink.clone())
            .finish(),
    );
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .on_thread_start(move || {
            // Dropping the guard would end the capture; the thread's end does.
            std::mem::forget(tracing::dispatcher::set_default(&log));
        })
        .build()?;
    Ok((runtime, lines))
}

/// The next item of a channel. The limit is reached only if none ever comes.
async fn next<T>(items: &mut mpsc::UnboundedReceiver<T>, what: &str) -> Result<T> {
    tokio::time::timeout(Duration::from_secs(30), items.recv())
        .await
        .with_context(|| format!("no {what}"))?
        .with_context(|| format!("no more {what}"))
}

/// A stored trigger whose action an earlier release accepted: the store opens,
/// the commit that fires it stands, and the log names the trigger and what is
/// wrong with its action. The release before ran both actions.
///
/// A declared trigger always fires after the commit, so no statement can fail.
#[test]
fn a_store_with_a_trigger_that_no_longer_parses_says_so_when_it_fires() -> Result<()> {
    for (action, reason) in [
        (
            "MATCH (a:A) RETURN a CREATE (:Log)",
            "CREATE cannot follow RETURN",
        ),
        ("CREATE (:Log) MATCH (a:A)", "A query cannot end with MATCH"),
    ] {
        let (runtime, mut lines) = logging_runtime()?;
        runtime.block_on(async {
            let dir = tempfile::tempdir()?;
            let path = dir.path().to_str().context("a path of UTF-8")?.to_owned();
            {
                let db = Uni::open(&path).build().await?;
                ok(
                    &db,
                    "CALL uni.plugin.declareTrigger('t.log', 'CREATE ON :A', 'CREATE (:Log)')",
                )
                .await?;
                db.shutdown().await?;
            }
            change_body(dir.path(), action)?;

            let db = Uni::open(&path).build().await?;
            assert_eq!(
                read(
                    &db.session(),
                    "CALL uni.plugin.listDeclared() YIELD qname, active RETURN qname, active",
                )
                .await?,
                [r#"[String("t.log"), Bool(true)]"#]
            );
            ok(&db, "CREATE (:A {i: 1})").await?;
            let line = loop {
                let line = next(&mut lines, "line about the trigger").await?;
                if line.contains("t.log") {
                    break line;
                }
            };
            assert!(line.contains(reason), "{action}: {line}");
            assert_eq!(
                read(
                    &db.session(),
                    "MATCH (n) WHERE n:A OR n:Log RETURN labels(n)"
                )
                .await?,
                [r#"[List([String("A")])]"#],
                "{action}"
            );
            db.shutdown().await?;
            anyhow::Ok(())
        })?;
    }
    Ok(())
}

/// A job of a plugin that runs a fixed statement, and reports each start.
struct StatementJob {
    definition: JobDefinition,
    statement: &'static str,
    starts: mpsc::UnboundedSender<()>,
}

impl BackgroundJobProvider for StatementJob {
    fn definition(&self) -> &JobDefinition {
        &self.definition
    }

    fn execute(&self, ctx: JobContext<'_>) -> Result<JobOutcome, FnError> {
        // A test that has seen enough no longer listens.
        let _ = self.starts.send(());
        ctx.host
            .ok_or_else(|| FnError::new(0x1, "no host"))?
            .execute_write_cypher(self.statement)?;
        Ok(JobOutcome::Done)
    }
}

/// Registers the job `jobs.text` that runs `statement`; returns its starts.
fn provide_job(db: &Uni, statement: &'static str) -> Result<mpsc::UnboundedReceiver<()>> {
    let (starts, receiver) = mpsc::unbounded_channel();
    let caps = CapabilitySet::from_iter_of([Capability::BackgroundJob { max_concurrent: 1 }]);
    let mut registrar = PluginRegistrar::new(PluginId::new("jobs"), &caps, db.plugin_registry());
    registrar.background_job(Arc::new(StatementJob {
        definition: JobDefinition {
            id: QName::new("jobs", "text"),
            schedule: Schedule::Manual,
            concurrency: ConcurrencyLimit::Exclusive,
            timeout: Duration::from_secs(5),
            retry: RetryPolicy::Never,
            docs: String::new(),
        },
        statement,
        starts,
    }))?;
    registrar.commit_to_registry()?;
    Ok(receiver)
}

/// A stored job names its provider and holds no statement; the provider's may
/// be one that an earlier release accepted. The list of jobs then says why the
/// run failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_job_whose_statement_no_longer_parses_is_listed_as_failed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().context("a path of UTF-8")?.to_owned();
    {
        let db = Uni::open(&path).build().await?;
        ok(&db, "CREATE (:A {i: 1})").await?;
        let _starts = provide_job(&db, "MATCH (a:A) RETURN a")?;
        ok(
            &db,
            "CALL uni.periodic.schedule('jobs.text', 'periodic', '1')",
        )
        .await?;
        db.shutdown().await?;
    }
    let db = Uni::open(&path).build().await?;
    let mut starts = provide_job(&db, "MATCH (a:A) RETURN a CREATE (:Log)")?;
    // One run at a time: the second starts once the first is recorded.
    next(&mut starts, "first run").await?;
    next(&mut starts, "second run").await?;
    let listed = read(
        &db.session(),
        "CALL uni.periodic.list() YIELD qname, consecutive_failures, last_error \
         WHERE qname = 'jobs.text' RETURN consecutive_failures > 0, last_error",
    )
    .await?;
    let [job] = listed.as_slice() else {
        panic!("one job: {listed:?}");
    };
    assert!(job.starts_with("[Bool(true), "), "{job}");
    assert!(job.contains("CREATE cannot follow RETURN"), "{job}");
    assert_eq!(
        read(&db.session(), "MATCH (n:Log) RETURN count(n)").await?,
        ["[Int(0)]"]
    );
    db.shutdown().await?;
    Ok(())
}

/// What a caller hands over as text fails for that caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_submitted_statement_with_a_clause_behind_return_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    ok(&db, "CREATE (:A {i: 1})").await?;
    for (call, clause) in [
        (
            "CALL uni.periodic.submit('MATCH (a:A) RETURN a CREATE (:Log)')",
            "CREATE",
        ),
        (
            "CALL uni.periodic.iterate('MATCH (a:A) RETURN a.i AS i MATCH (b:A) RETURN b.i AS j', \
             'CREATE (:Log)', '{}')",
            "MATCH",
        ),
    ] {
        let error = run(&db, call)
            .await
            .err()
            .ok_or_else(|| anyhow!("{call} ran"))?
            .to_string();
        let reason = format!("{clause} cannot follow RETURN");
        assert!(error.contains(&reason), "{call}: {error}");
    }
    assert_eq!(
        read(&db.session(), "MATCH (n:Log) RETURN count(n)").await?,
        ["[Int(0)]"]
    );
    Ok(())
}

/// A stored Locy rule that an earlier release accepted: the open fails and
/// names the file and the fault, or leaves the rule out if told to, and keeps
/// its source. The release before evaluated the rule.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_store_with_a_rule_that_no_longer_parses_names_it() -> Result<()> {
    const RULE: &str =
        "CREATE RULE seen AS MATCH (a:A) WHERE EXISTS { MATCH (b:A) RETURN b } YIELD KEY a";
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().context("a path of UTF-8")?.to_owned();
    {
        let db = Uni::open(&path).build().await?;
        db.rules().register(RULE).await?;
        db.shutdown().await?;
    }
    let file = dir.path().join("catalog/locy_rules.json");
    let mut stored: serde_json::Value = serde_json::from_slice(&std::fs::read(&file)?)?;
    let source = &mut stored["rules"][0]["source"];
    assert_eq!(*source, RULE, "premise");
    let old = RULE.replace("RETURN b }", "RETURN b MATCH (c:A) RETURN c }");
    *source = old.clone().into();
    std::fs::write(&file, serde_json::to_vec(&stored)?)?;

    let error = Uni::open(&path)
        .build()
        .await
        .err()
        .ok_or_else(|| anyhow!("the store opened"))?
        .to_string();
    assert!(
        error.contains("locy_rules.json") && error.contains("MATCH cannot follow RETURN"),
        "{error}"
    );

    let db = Uni::open(&path)
        .skip_invalid_locy_rules(true)
        .build()
        .await?;
    assert!(db.rules().list().is_empty(), "{:?}", db.rules().list());
    db.shutdown().await?;
    let kept: serde_json::Value = serde_json::from_slice(&std::fs::read(&file)?)?;
    assert_eq!(kept["rules"][0]["source"], old);
    Ok(())
}

// ---------------------------------------------------------------------------
// Reading what the statement wrote
// ---------------------------------------------------------------------------

/// Was `array_has does not support type LargeBinary` for a label, and `No field
/// named "r._labels"` for a type.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_label_of_a_written_node_is_checked() -> Result<()> {
    expect_each(
        &[],
        &[
            (
                "CREATE (n:Q {a: 1}) WITH n MATCH (n:Q {a: 1}) RETURN n.a",
                &["[Int(1)]"],
            ),
            (
                "CREATE (n:Q {a: 1}) MATCH (n:Q {a: 1}) RETURN n.a",
                &["[Int(1)]"],
            ),
            ("CREATE (n:Q {a: 1}) WITH n MATCH (n:X) RETURN n.a", &[]),
            (
                "CREATE (n:Q) RETURN n:Q, n:X",
                &["[Bool(true), Bool(false)]"],
            ),
            (
                "CREATE (n:Q {a: 1}) WITH n WHERE n:Q RETURN n.a",
                &["[Int(1)]"],
            ),
            ("CREATE (n:Q {a: 1}) WITH n WHERE n:X RETURN n.a", &[]),
            ("MERGE (n:Q:X {a: 1}) RETURN n:Q AND n:X", &["[Bool(true)]"]),
            ("CREATE (n:Q) RETURN hasLabel(n, 'Q')", &["[Bool(true)]"]),
            (
                "CREATE (:Q)-[r:RS]->(:Q) RETURN r:RS, r:XX",
                &["[Bool(true), Bool(false)]"],
            ),
        ],
    )
    .await
}

/// Was `Sub-plan error: No field named "n.a"` for every property.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subquery_reads_a_written_node() -> Result<()> {
    expect_each(
        &["CREATE (:Other {a: 1})"],
        &[
            (
                "CREATE (n:Q {a: 1}) CALL { WITH n RETURN n.a AS o } RETURN o",
                &["[Int(1)]"],
            ),
            (
                "CREATE (n:Q {a: 1}) RETURN EXISTS { MATCH (n) WHERE n.a = 1 } AS o",
                &["[Bool(true)]"],
            ),
            (
                "CREATE (n:Q {a: 1}) RETURN EXISTS { MATCH (n) WHERE n.a = 2 } AS o",
                &["[Bool(false)]"],
            ),
            (
                "CREATE (n:Q {a: 1}) RETURN EXISTS { (n:Q) } AS o",
                &["[Bool(true)]"],
            ),
            (
                "CREATE (n:Q {a: 1}) RETURN COUNT { MATCH (m:Other) WHERE m.a = n.a } AS o",
                &["[Int(1)]"],
            ),
            (
                "CREATE (n:Q {a: 1}) RETURN COLLECT { WITH n RETURN n.a AS x } AS o",
                &["[List([Int(1)])]"],
            ),
            (
                "MERGE (n:Q {a: 1}) CALL { WITH n RETURN n.missing AS o } RETURN o",
                &["[Null]"],
            ),
            (
                "CREATE (:Q)-[r:RS {w: 3}]->(:Q) CALL { WITH r RETURN r.w AS o } RETURN o",
                &["[Int(3)]"],
            ),
        ],
    )
    .await
}

/// A node or relationship handed on whole has all its properties, under any name
/// and in a subquery. Those not declared, or not read elsewhere, were null.
#[tokio::test]
async fn a_whole_element_keeps_its_properties_under_another_name() -> Result<()> {
    const DATA: &str = "CREATE (:N {v: 1, x: 7})-[:R {w: 2, u: 8}]->(:N {v: 3, x: 9})";
    let undeclared = [DATA];
    let declared = [
        "CREATE LABEL N (v INT)",
        "CREATE EDGE TYPE R (w INT) FROM N TO N",
        DATA,
    ];
    for setup in [&undeclared[..], &declared[..]] {
        let both = &["[Int(1), Int(7)]", "[Int(3), Int(9)]"][..];
        let edge = &["[Int(2), Int(8)]"][..];
        let one = &["[Int(0)]", "[Int(1)]"][..];
        expect_each(
            setup,
            &[
                ("MATCH (s:N) WITH coalesce(s, s) AS z RETURN z.v, z.x", both),
                (
                    "MATCH (s:N) WITH CASE WHEN true THEN s END AS z RETURN z.v, z['x']",
                    both,
                ),
                (
                    "MATCH (s:N) WITH coalesce(s, s) AS z WHERE z.x = 7 RETURN z.v, z.x",
                    &both[..1],
                ),
                (
                    "MATCH ()-[r:R]->() WITH coalesce(r, r) AS z RETURN z.w, z.u",
                    edge,
                ),
                (
                    "MATCH (s:N) UNWIND COLLECT { WITH s AS z RETURN [z.v, z.x] } AS p \
                     RETURN p[0], p[1]",
                    both,
                ),
                (
                    "MATCH ()-[r:R]->() UNWIND COLLECT { WITH r AS z RETURN [z.w, z.u] } AS p \
                     RETURN p[0], p[1]",
                    edge,
                ),
                (
                    "MATCH (s:N) RETURN \
                     COUNT { WITH s AS z WITH z AS y MATCH (q:N) WHERE q.x = y.x + 2 }",
                    one,
                ),
                (
                    "MATCH (s:N) RETURN \
                     COUNT { WITH coalesce(s, s) AS z MATCH (q:N) WHERE q.v = z.v + 2 }",
                    one,
                ),
                (
                    "MATCH (s:N) WHERE EXISTS { WITH s AS z MATCH (q:N) \
                     WHERE EXISTS { WITH z AS y MATCH (p:N) WHERE p.x = y.x + 2 } RETURN q } \
                     RETURN s.v, s.x",
                    &both[..1],
                ),
            ],
        )
        .await?;
    }
    Ok(())
}

/// The first relationship of a type was not found by a pattern without a type
/// in the statement that wrote it; the next statement found it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_relationship_of_a_type_is_read_back() -> Result<()> {
    let create = "CREATE (n:Q)-[c:New {w: 1}]->(m:Q)";
    for (rest, want) in [
        ("WITH n, m MATCH (n)-[x]->(m) RETURN x.w", "[Int(1)]"),
        ("WITH n, c, m MATCH (n)-[c]->(m) RETURN c.w", "[Int(1)]"),
        (
            "WITH n MATCH (n)-[x]->() RETURN type(x)",
            "[String(\"New\")]",
        ),
        ("WITH m MATCH ()-[x]->(m) RETURN x.w", "[Int(1)]"),
        ("WITH n RETURN COUNT { (n)-->() }", "[Int(1)]"),
    ] {
        let statement = format!("{create} {rest}");
        let db = Uni::in_memory().build().await?;
        assert_eq!(ok(&db, &statement).await?, [want], "{statement}");

        let db = Uni::in_memory().build().await?;
        let tx = db.session().tx().await?;
        let prepared = tx.prepare(&statement).await?;
        let result = prepared.execute(&[]).await?;
        assert_eq!(result.rows().len(), 1, "prepared: {statement}");
        assert_eq!(
            format!("{:?}", result.rows()[0].values()),
            want,
            "prepared: {statement}"
        );
        tx.rollback();
    }
    Ok(())
}

/// A statement that is refused leaves no relationship type behind.
#[tokio::test]
async fn a_refused_statement_names_no_type() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let refused = run(
        &db,
        "CREATE (n)-[:Ghost]->(m) WITH n MATCH (n)-[x]->() RETURN unknown",
    )
    .await;
    assert!(refused.is_err(), "{refused:?}");
    let known = db.schema_manager().schema().edge_type_id_unified("Ghost");
    assert_eq!(known, None);
    Ok(())
}

// ---------------------------------------------------------------------------
// Names
// ---------------------------------------------------------------------------

/// Was `Unknown function 'd\u{1}0twice'`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_function_named_in_one_pair_of_backticks_is_found() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    ok(
        &db,
        r#"CALL uni.plugin.declareFunction('d.twice', '$x * 2', 'int', '["x"]')"#,
    )
    .await?;
    for name in ["d.twice", "`d.twice`", "`d`.`twice`", "d.`twice`"] {
        let got = read(&db.session(), &format!("RETURN {name}(4) AS v")).await?;
        assert_eq!(got, ["[Int(8)]"], "{name}");
    }
    let error = db
        .session()
        .query("RETURN `d.none`(4) AS v")
        .await
        .err()
        .ok_or_else(|| anyhow!("an unknown function ran"))?
        .to_string();
    assert!(error.contains("d.none"), "{error:?}");
    assert!(!error.contains('\u{1}'), "{error:?}");
    Ok(())
}

/// Was an internal error with the path of the manifest file.
#[tokio::test]
async fn an_unknown_snapshot_is_not_found() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    ok(&db, "CREATE (:D {a: 1})").await?;
    db.flush().await?;
    let mut session = db.session();
    let query = session
        .query("MATCH (d:D) RETURN d.a VERSION AS OF 'nowhere'")
        .await
        .map(drop);
    let pin = session.pin_to_version("nowhere").await;
    for (route, outcome) in [("query", query), ("pin", pin)] {
        match outcome {
            Err(e @ UniError::SnapshotNotFound { .. }) => {
                let text = e.to_string();
                assert!(text.contains("nowhere"), "{route}: {text}");
                assert!(!text.contains("manifests"), "{route}: {text}");
            }
            other => panic!("{route}: {other:?}"),
        }
    }
    Ok(())
}

/// `ALTER LABEL Zzz ADD PROPERTY q INT32` succeeded for a label that is not
/// there, and said the second time that the property exists.
#[tokio::test]
async fn altering_what_is_not_declared_is_refused() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    ok(&db, "CREATE LABEL Known (a INT)").await?;
    // Of rows alone, as nothing declares them.
    ok(&db, "CREATE (:Rows {a: 1})-[:LINKS {a: 1}]->(:Rows)").await?;
    let mut wrong = Vec::new();
    for action in [
        "ADD PROPERTY q INT",
        "DROP PROPERTY a",
        "RENAME PROPERTY a TO b",
        "SET PROPERTY a DESCRIPTION 'x'",
        "SET DESCRIPTION 'x'",
        "DROP DESCRIPTION",
    ] {
        for (kind, name) in [
            ("LABEL", "Nothing"),
            ("LABEL", "Rows"),
            ("LABEL", "known"),
            ("EDGE TYPE", "NOTHING"),
            ("EDGE TYPE", "LINKS"),
        ] {
            let statement = format!("ALTER {kind} {name} {action}");
            match run(&db, &statement).await {
                Err(UniError::LabelNotFound { label, .. }) if kind == "LABEL" && label == name => {}
                Err(UniError::EdgeTypeNotFound { edge_type, .. })
                    if kind == "EDGE TYPE" && edge_type == name => {}
                other => wrong.push(format!("{statement}: {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    ok(&db, "ALTER LABEL Known ADD PROPERTY q INT").await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// The nodes of a search
// ---------------------------------------------------------------------------

/// Another label's declaration of `title` typed that of the nodes found:
/// `column types must match schema types, expected Utf8 but found LargeBinary`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_nodes_of_a_search_have_the_types_of_their_own_label() -> Result<()> {
    for flushed in [false, true] {
        let db = Uni::in_memory().config(no_background()).build().await?;
        db.schema()
            .label("Doc")
            .property_nullable("emb", DataType::Vector { dimensions: 2 })
            .property_nullable("n", DataType::Int64)
            .done()
            .label("Paper")
            .property_nullable("title", DataType::String)
            .property_nullable("n", DataType::String)
            .done()
            .label("Book")
            .property_nullable("n", DataType::Float64)
            .done()
            .apply()
            .await?;
        ok(
            &db,
            "CREATE (:Doc {title: 't', n: 5, emb: [1.0, 0.0]})-[:BY]->(:Author {name: 'x'})",
        )
        .await?;
        if flushed {
            db.flush().await?;
        }
        let search = "CALL uni.vector.query('Doc', 'emb', [1.0, 0.0], 10) YIELD node, score";
        let by_row = "UNWIND ['Doc'] AS l CALL uni.vector.query(l, 'emb', [1.0, 0.0], 10) \
                      YIELD node, score";
        for call in [search, by_row] {
            for (rest, want) in [
                ("RETURN node.title, node.n", r#"[String("t"), Int(5)]"#),
                (
                    "MATCH (node)-[:BY]->(a:Author) RETURN node.title, collect(a.name)",
                    r#"[String("t"), List([String("x")])]"#,
                ),
            ] {
                let statement = format!("{call} {rest}");
                let got = read(&db.session(), &statement).await?;
                assert_eq!(got, [want], "flushed: {flushed}: {statement}");
            }
        }
    }
    Ok(())
}
