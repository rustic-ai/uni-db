// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A declared CRDT property holds its declared form before a flush.
//!
//! Cypher writes a CRDT as JSON text. The write path validated that text but
//! stored it unchanged, so an unflushed vertex held a `String` where a flushed
//! one holds the CRDT map: `RETURN d` (and a node carried through `collect` /
//! `UNWIND`) gave the text before a flush and the map after it, while
//! `RETURN d.tags`, which normalizes on read, gave the map either way.
//!
//! The flush hashes the buffered property map into the content UID it
//! registers, and fork diff / promote hash what they read back, so the two
//! forms also hashed differently. Map-valued properties additionally hashed
//! in `HashMap` iteration order, which differs between equal maps.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(crdt_declared_form_in_l0)'

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::{Result, anyhow};
use uni_db::{CrdtType, DataType, PromotePattern, Session, Uni, UniConfig, Value};

use super::endpoint_conformance_writer_features::copy_tree;

/// A valid ORSet holding `"x"`, as Cypher writes one.
const ORSET: &str = r#"{"t":"os","d":{"dots":{"x":[["a",1]]},"vv":{"a":1}}}"#;

/// A valid ORSet holding `"y"`.
const ORSET_Y: &str = r#"{"t":"os","d":{"dots":{"y":[["b",1]]},"vv":{"b":1}}}"#;

/// An ORSet whose dot lies beyond its version vector: parses, fails validation.
const INVALID_ORSET: &str = r#"{"t":"os","d":{"dots":{"x":[["a",2]]},"vv":{"a":1}}}"#;

/// A valid GCounter: the wrong variant for an ORSet column.
const GCOUNTER: &str = r#"{"t":"gc","d":{"counts":{"a":3}}}"#;

fn config() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: usize::MAX,
        disable_fork_sweeper: true,
        ..Default::default()
    }
}

/// The map form a flushed `tags` column reads back as for `json`.
fn declared(json: &str) -> Result<Value> {
    let crdt = uni_crdt::decode(json)?.into_inner();
    Ok(Value::from(serde_json::to_value(crdt)?))
}

async fn declare(db: &Uni) -> Result<()> {
    db.schema()
        .label("Doc")
        .property("id", DataType::Int64)
        .property_nullable("tags", DataType::Crdt(CrdtType::ORSet))
        .apply()
        .await?;
    Ok(())
}

async fn run(session: &Session, stmt: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(stmt)
        .await
        .map_err(|e| anyhow!("`{stmt}` failed: {e}"))?;
    tx.commit().await?;
    Ok(())
}

/// `tags` of a whole-node result value, in either node encoding.
fn node_tags(v: &Value) -> Value {
    match v {
        Value::Node(n) => n.properties.get("tags").cloned().unwrap_or(Value::Null),
        Value::Map(m) => m.get("tags").cloned().unwrap_or(Value::Null),
        other => Value::String(format!("not a node: {other:?}")),
    }
}

/// The queries that read `tags` of `:Doc {id: 1}`, each returning `v`, and how
/// to take `tags` out of `v`.
const READS: [(&str, bool); 4] = [
    ("MATCH (d:Doc {id: 1}) RETURN d.tags AS v", false),
    ("MATCH (d:Doc {id: 1}) RETURN d AS v", true),
    (
        "MATCH (d:Doc {id: 1}) WITH collect(d) AS ds UNWIND ds AS x RETURN x AS v",
        true,
    ),
    (
        "MATCH (d:Doc {id: 1}) RETURN properties(d)['tags'] AS v",
        false,
    ),
];

/// Every read of `tags`, through a session or an open transaction.
async fn reads_via<F, Fut>(query: F) -> Result<Vec<(String, Value)>>
where
    F: Fn(&'static str) -> Fut,
    Fut: std::future::Future<Output = Result<uni_db::QueryResult>>,
{
    let mut out = Vec::new();
    for (q, whole) in READS {
        let rows = query(q).await.map_err(|e| anyhow!("{q}: {e}"))?;
        assert_eq!(rows.rows().len(), 1, "{q}: one row");
        let v = rows.rows()[0].value("v").cloned().unwrap_or(Value::Null);
        out.push((q.to_string(), if whole { node_tags(&v) } else { v }));
    }
    Ok(out)
}

async fn reads(session: &Session) -> Result<Vec<(String, Value)>> {
    reads_via(|q| async move { Ok(session.query(q).await?) }).await
}

/// Mismatches of `got` against `want`, labelled with `stage`.
fn check(stage: &str, got: &[(String, Value)], want: &Value) -> Vec<String> {
    got.iter()
        .filter(|(_, v)| v != want)
        .map(|(q, v)| format!("{stage}: `{q}` gave {v:?}, want {want:?}"))
        .collect()
}

/// The statements that write [`ORSET`] into `tags` of `:Doc {id: 1}`, each
/// after its setup statement.
fn cypher_writes() -> Vec<(&'static str, String)> {
    vec![
        ("", format!("CREATE (:Doc {{id: 1, tags: '{ORSET}'}})")),
        (
            "CREATE (:Doc {id: 1})",
            format!("MATCH (d:Doc {{id: 1}}) SET d.tags = '{ORSET}'"),
        ),
        (
            "",
            format!("MERGE (d:Doc {{id: 1}}) ON CREATE SET d.tags = '{ORSET}'"),
        ),
        (
            "CREATE (:Doc {id: 1})",
            format!("MERGE (d:Doc {{id: 1}}) ON MATCH SET d.tags = '{ORSET}'"),
        ),
        (
            "CREATE (:Doc {id: 1})",
            format!("MATCH (d:Doc {{id: 1}}) SET d += {{tags: '{ORSET}'}}"),
        ),
        (
            "CREATE (:Doc {id: 1})",
            format!("MATCH (d:Doc {{id: 1}}) SET d = {{id: 1, tags: '{ORSET}'}}"),
        ),
        (
            "",
            format!("UNWIND ['{ORSET}'] AS t CREATE (:Doc {{id: 1, tags: t}})"),
        ),
    ]
}

/// Every Cypher write path stores the declared form: inside its transaction,
/// committed, and flushed.
#[tokio::test]
async fn crdt_declared_form_in_l0_cypher_write_paths() -> Result<()> {
    let want = declared(ORSET)?;
    let mut failures = Vec::new();
    for (setup, write) in cypher_writes() {
        let db = Uni::in_memory().config(config()).build().await?;
        declare(&db).await?;
        let session = db.session();
        if !setup.is_empty() {
            run(&session, setup).await?;
        }
        let tx = session.tx().await?;
        tx.execute(&write)
            .await
            .map_err(|e| anyhow!("`{write}`: {e}"))?;
        let in_tx = reads_via(|q| {
            let tx = &tx;
            async move { Ok(tx.query(q).await?) }
        })
        .await?;
        failures.extend(check(&format!("{write} [in tx]"), &in_tx, &want));
        tx.commit().await?;
        failures.extend(check(
            &format!("{write} [committed]"),
            &reads(&session).await?,
            &want,
        ));
        db.flush().await?;
        failures.extend(check(
            &format!("{write} [flushed]"),
            &reads(&session).await?,
            &want,
        ));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// Bulk insert stores the declared form, given the CRDT as JSON text or as
/// a map in any key order.
#[tokio::test]
async fn crdt_declared_form_in_l0_bulk_insert() -> Result<()> {
    let want = declared(ORSET)?;
    let mut failures = Vec::new();
    for (name, tags) in [
        ("text", Value::String(ORSET.to_string())),
        (
            "map",
            Value::from(serde_json::from_str::<serde_json::Value>(ORSET)?),
        ),
    ] {
        let db = Uni::in_memory().config(config()).build().await?;
        declare(&db).await?;
        let session = db.session();
        let tx = session.tx().await?;
        let row = HashMap::from([
            ("id".to_string(), Value::Int(1)),
            ("tags".to_string(), tags),
        ]);
        tx.bulk_insert_vertices("Doc", vec![row]).await?;
        tx.commit().await?;
        failures.extend(check(
            &format!("bulk {name} [committed]"),
            &reads(&session).await?,
            &want,
        ));
        db.flush().await?;
        failures.extend(check(
            &format!("bulk {name} [flushed]"),
            &reads(&session).await?,
            &want,
        ));
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// A fork's own write holds the declared form before and after the fork's
/// flush, and a WAL replay restores the declared form.
#[tokio::test]
async fn crdt_declared_form_in_l0_fork_and_wal_replay() -> Result<()> {
    let want = declared(ORSET)?;
    let mut failures = Vec::new();

    let dir = tempfile::TempDir::new()?;
    let crashed = tempfile::TempDir::new()?;
    let path = dir.path().to_str().ok_or_else(|| anyhow!("path"))?;
    {
        let db = Uni::open(path).config(config()).build().await?;
        declare(&db).await?;
        let session = db.session();
        run(&session, "CREATE (:Doc {id: 0})").await?;
        db.flush().await?;
        let fork = session.fork("f").await?;
        run(&fork, &format!("CREATE (:Doc {{id: 1, tags: '{ORSET}'}})")).await?;
        failures.extend(check("fork [committed]", &reads(&fork).await?, &want));
        fork.flush().await?;
        failures.extend(check("fork [flushed]", &reads(&fork).await?, &want));
        drop(fork);

        // Left unflushed on primary, and the store copied while open, as a
        // crash leaves it: only the WAL holds the vertex at the reopen. (A
        // clean shutdown flushes it.)
        run(
            &session,
            &format!("CREATE (:Doc {{id: 1, tags: '{ORSET}'}})"),
        )
        .await?;
        failures.extend(check("primary [committed]", &reads(&session).await?, &want));
        copy_tree(dir.path(), crashed.path())?;
        db.shutdown().await?;
    }
    let crashed_path = crashed.path().to_str().ok_or_else(|| anyhow!("path"))?;
    let db = Uni::open(crashed_path).config(config()).build().await?;
    let session = db.session();
    failures.extend(check("wal replay", &reads(&session).await?, &want));
    db.flush().await?;
    failures.extend(check(
        "wal replay [flushed]",
        &reads(&session).await?,
        &want,
    ));
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// An invalid or wrong-variant CRDT payload is refused on every write path.
#[tokio::test]
async fn crdt_declared_form_in_l0_refuses_invalid_payloads() -> Result<()> {
    let mut failures = Vec::new();
    // Quoted, each is JSON text; the bare `5` is an integer, not a CRDT.
    for bad in [INVALID_ORSET, GCOUNTER, "not json", "5"] {
        for (setup, write) in cypher_writes() {
            let write = if bad == "5" {
                write.replace(&format!("'{ORSET}'"), "5")
            } else {
                write.replace(ORSET, bad)
            };
            let db = Uni::in_memory().config(config()).build().await?;
            declare(&db).await?;
            let session = db.session();
            if !setup.is_empty() {
                run(&session, setup).await?;
            }
            let tx = session.tx().await?;
            let r = tx.execute(&write).await;
            tx.rollback();
            if r.is_ok() {
                failures.push(format!("`{write}` was accepted"));
            }
        }
        for tags in [
            Value::String(bad.to_string()),
            serde_json::from_str::<serde_json::Value>(bad)
                .map(Value::from)
                .unwrap_or(Value::Int(0)),
            Value::Float(5.0),
        ] {
            let db = Uni::in_memory().config(config()).build().await?;
            declare(&db).await?;
            let tx = db.session().tx().await?;
            let row = HashMap::from([
                ("id".to_string(), Value::Int(1)),
                ("tags".to_string(), tags.clone()),
            ]);
            let r = tx.bulk_insert_vertices("Doc", vec![row]).await;
            tx.rollback();
            if r.is_ok() {
                failures.push(format!("bulk insert of {tags:?} was accepted"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// Promote pairs a fork's CRDT-bearing vertex with primary's twin.
///
/// Primary writes `:Doc {id: 2}` after the fork point and flushes it; the
/// fork writes the identical vertex. The fork's row is new to the diff, so
/// promote must find primary's twin through the UID index, which holds the
/// UID the flush computed from the buffered properties. That UID must equal
/// the one computed from the fork row read back, or the twin is inserted
/// again. A fork-only vertex is inserted exactly once.
#[tokio::test]
async fn crdt_declared_form_in_l0_promote_pairs_twins() -> Result<()> {
    // Repeated: the UID of a map once depended on `HashMap` iteration order.
    for round in 0..8 {
        let dir = tempfile::TempDir::new()?;
        let path = dir.path().to_str().ok_or_else(|| anyhow!("path"))?;
        let db = Uni::open(path).config(config()).build().await?;
        declare(&db).await?;
        let session = db.session();
        run(
            &session,
            &format!("CREATE (:Doc {{id: 1, tags: '{ORSET}'}})"),
        )
        .await?;
        db.flush().await?;
        let fork = session.fork("p").await?;
        run(
            &fork,
            &format!("CREATE (:Doc {{id: 2, tags: '{ORSET_Y}'}})"),
        )
        .await?;
        run(&fork, &format!("CREATE (:Doc {{id: 3, tags: '{ORSET}'}})")).await?;
        fork.flush().await?;
        drop(fork);
        run(
            &session,
            &format!("CREATE (:Doc {{id: 2, tags: '{ORSET_Y}'}})"),
        )
        .await?;
        db.flush().await?;

        let report = db
            .promote_from_fork("p", &[PromotePattern::label("Doc")])
            .await?;
        assert_eq!(
            report.vertices_inserted, 1,
            "round {round}: only the fork-only :Doc {{id: 3}} is new: {report:?}"
        );
        let rows = session
            .query("MATCH (d:Doc) RETURN d.id AS id ORDER BY id")
            .await?;
        let ids: Vec<Value> = rows
            .rows()
            .iter()
            .map(|r| r.value("id").cloned().unwrap_or(Value::Null))
            .collect();
        assert_eq!(
            ids,
            vec![Value::Int(1), Value::Int(2), Value::Int(3)],
            "round {round}: one vertex per id"
        );
        db.shutdown().await?;
    }
    Ok(())
}

/// The node a writing statement returns holds the declared form too.
#[tokio::test]
async fn crdt_declared_form_in_l0_returned_by_the_write() -> Result<()> {
    let want = declared(ORSET)?;
    let mut failures = Vec::new();
    for (setup, write) in cypher_writes() {
        let db = Uni::in_memory().config(config()).build().await?;
        declare(&db).await?;
        let session = db.session();
        if !setup.is_empty() {
            run(&session, setup).await?;
        }
        let returning = if write.starts_with("UNWIND") || write.starts_with("CREATE") {
            write.replace("CREATE (:Doc", "CREATE (d:Doc") + " RETURN d AS v"
        } else {
            format!("{write} RETURN d AS v")
        };
        let tx = session.tx().await?;
        let rows = tx
            .query(&returning)
            .await
            .map_err(|e| anyhow!("`{returning}`: {e}"))?;
        tx.rollback();
        let got = rows
            .rows()
            .first()
            .and_then(|r| r.value("v"))
            .map(node_tags)
            .unwrap_or(Value::Null);
        if got != want {
            failures.push(format!("`{returning}` returned {got:?}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}
