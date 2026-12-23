// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! One workload through every write path: Cypher `CREATE` and `MERGE`, an
//! unwound `CREATE`, the batch API, the bulk writer, the appender, `SET`, and a
//! Locy `DERIVE`. Each gives the verdict the constraint's definition gives,
//! whether the row it is compared with is unflushed, flushed, compacted or read
//! back after a reopen.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_common::core::id::Vid;
use uni_db::api::bulk::EdgeData;
use uni_db::{DataType, Uni, Value};

use super::{scalar, verdict, write};

/// What the new row has in place of the key.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Row {
    Absent,
    Null,
    /// The stored value, spelled as given.
    Equal,
    Different,
}

const ROWS: [Row; 4] = [Row::Absent, Row::Null, Row::Equal, Row::Different];
const STAGES: [&str; 4] = ["unflushed", "flushed", "compacted", "reopened"];

/// A key type: the stored value, the same value as another writer spells it,
/// and another value.
struct Kind {
    name: &'static str,
    data_type: DataType,
    stored: &'static str,
    equal: &'static str,
    different: &'static str,
}

fn kinds() -> Vec<Kind> {
    let kind = |name, data_type, stored, equal, different| Kind {
        name,
        data_type,
        stored,
        equal,
        different,
    };
    vec![
        kind("string", DataType::String, "'a|b'", "'a|b'", "'a'"),
        kind("int", DataType::Int64, "7", "7", "8"),
        kind("float", DataType::Float64, "0.0", "-0.0", "0.5"),
        kind("bool", DataType::Bool, "true", "true", "false"),
        kind(
            "date",
            DataType::Date,
            "date('2020-01-01')",
            "date('2020-01-01')",
            "date('2020-01-02')",
        ),
        kind(
            "datetime",
            DataType::DateTime,
            "datetime('2020-01-01T10:00:00Z')",
            "datetime('2020-01-01T10:00:00Z')",
            "datetime('2020-01-01T10:00:01Z')",
        ),
        kind(
            "list",
            DataType::List(Box::new(DataType::Int64)),
            "[1, 2]",
            "[1, 2]",
            "[2, 1]",
        ),
        kind(
            "any",
            DataType::CypherValue,
            "[1, 'x']",
            "[1.0, 'x']",
            "[1]",
        ),
    ]
}

const VERTEX_PATHS: [&str; 8] = [
    "CREATE",
    "UNWIND CREATE",
    "MERGE",
    "SET",
    "SET label",
    "batch",
    "bulk",
    "appender",
];
const EDGE_PATHS: [&str; 5] = ["CREATE", "UNWIND CREATE", "SET", "batch", "bulk"];

/// Runs `cypher` with the row in `$v` (absent rows leave the property out).
async fn cypher(tx: &uni_db::Transaction, cypher: &str, v: Option<&Value>) -> Result<()> {
    let text = match v {
        Some(_) => cypher.replace("{v}", "{v: $v}").replace(", v}", ", v: $v}"),
        None => cypher.replace("{v}", "").replace(", v}", "}"),
    };
    tx.execute_with(&text)
        .param("v", v.cloned().unwrap_or(Value::Null))
        .run()
        .await?;
    Ok(())
}

fn props(v: Option<&Value>) -> HashMap<String, Value> {
    v.map(|v| ("v".to_string(), v.clone()))
        .into_iter()
        .collect()
}

/// Whether `path` accepts a new vertex of `label` with `v`; leaves nothing
/// behind.
async fn vertex(db: &Uni, path: &str, label: &str, v: Option<&Value>) -> Result<bool> {
    let tx = db.session().tx().await?;
    let outcome = match path {
        "CREATE" => cypher(&tx, &format!("CREATE (:{label} {{v}})"), v).await,
        "UNWIND CREATE" => {
            cypher(&tx, &format!("UNWIND [1] AS i CREATE (:{label} {{v}})"), v).await
        }
        // The key it merges on is not the constrained one.
        "MERGE" => cypher(&tx, &format!("MERGE (:{label} {{k: 99, v}})"), v)
            .await
            .or_else(|e| {
                // MERGE on a null property is refused as such, before any
                // constraint.
                if v.is_some_and(Value::is_null) && label == "P" {
                    Ok(())
                } else {
                    Err(e)
                }
            }),
        "SET" => {
            // A row that may lack the key takes it later; one that may not gets
            // the label once it has it.
            let (before, target, after) = if matches!(label, "P" | "C") {
                (format!("CREATE (:{label} {{k: 50}})"), label, None)
            } else {
                let last = format!("MATCH (s:Spare {{k: 50}}) SET s:{label}");
                ("CREATE (:Spare {k: 50})".to_string(), "Spare", Some(last))
            };
            tx.execute(&before).await?;
            let set = match v {
                Some(_) => format!("MATCH (s:{target} {{k: 50}}) SET s.v = $v"),
                None => format!("MATCH (s:{target} {{k: 50}}) REMOVE s.v"),
            };
            let set = tx
                .execute_with(&set)
                .param("v", v.cloned().unwrap_or(Value::Null))
                .run()
                .await;
            match (set, after) {
                (Err(e), _) => Err(e.into()),
                (Ok(_), Some(last)) => tx.execute(&last).await.map(|_| ()).map_err(Into::into),
                (Ok(_), None) => Ok(()),
            }
        }
        "SET label" => match cypher(&tx, "CREATE (:Fresh {v})", v).await {
            Ok(()) => cypher(&tx, &format!("MATCH (s:Fresh) SET s:{label}"), None).await,
            Err(e) => Err(e),
        },
        "batch" => tx
            .bulk_insert_vertices(label, vec![props(v)])
            .await
            .map(|_| ())
            .map_err(Into::into),
        "bulk" => {
            let mut bulk = tx.bulk_writer().build()?;
            let done = bulk
                .insert_vertices(label, vec![props(v)])
                .await
                .map(|_| ());
            bulk.abort().await?;
            done.map_err(Into::into)
        }
        _ => {
            let mut appender = tx.appender(label).batch_size(1).build()?;
            let done = appender.append(props(v)).await;
            appender.abort().await?;
            done.map_err(Into::into)
        }
    };
    tx.rollback();
    verdict(outcome)
}

/// Edge form of [`vertex`].
async fn edge(db: &Uni, path: &str, edge_type: &str, v: Option<&Value>, x: Vid) -> Result<bool> {
    let tx = db.session().tx().await?;
    let outcome = match path {
        "CREATE" => {
            cypher(
                &tx,
                &format!("MATCH (x:X) CREATE (x)-[:{edge_type} {{v}}]->(x)"),
                v,
            )
            .await
        }
        "UNWIND CREATE" => {
            cypher(
                &tx,
                &format!("MATCH (x:X) UNWIND [1] AS i CREATE (x)-[:{edge_type} {{v}}]->(x)"),
                v,
            )
            .await
        }
        "SET" => {
            let set = match v {
                Some(_) => format!("MATCH ()-[r:{edge_type} {{k: 2}}]->() SET r.v = $v"),
                None => format!("MATCH ()-[r:{edge_type} {{k: 2}}]->() REMOVE r.v"),
            };
            tx.execute_with(&set)
                .param("v", v.cloned().unwrap_or(Value::Null))
                .run()
                .await
                .map(|_| ())
                .map_err(Into::into)
        }
        "batch" => tx
            .bulk_insert_edges(edge_type, vec![(x, x, props(v))])
            .await
            .map_err(Into::into),
        _ => {
            let mut bulk = tx.bulk_writer().build()?;
            let done = bulk
                .insert_edges(edge_type, vec![EdgeData::new(x, x, props(v))])
                .await
                .map(|_| ());
            bulk.abort().await?;
            done.map_err(Into::into)
        }
    };
    tx.rollback();
    verdict(outcome)
}

/// Whether a Locy `DERIVE` of a vertex and of an edge with the row's value is
/// accepted. The rule reads the value from a source vertex.
async fn derive(db: &Uni, owner: &str, is_edge: bool, v: Option<&Value>) -> Result<bool> {
    let tx = db.session().tx().await?;
    cypher(&tx, "CREATE (:Src {v})", v).await?;
    let head = if is_edge {
        format!("(s)-[:{owner} {{v: s.v}}]->(s)")
    } else {
        format!("(NEW n:{owner} {{v: s.v}})<-[:FROM]-(s)")
    };
    let outcome = tx
        .locy(&format!(
            "CREATE RULE mk AS MATCH (s:Src) DERIVE {head}\nDERIVE mk"
        ))
        .await;
    tx.rollback();
    verdict(outcome)
}

/// `UNIQUE` on `P` and `R`, `NODE KEY` on `K` and `RK`.
async fn declare(db: &Uni, data_type: &DataType) -> Result<()> {
    let t = || data_type.clone();
    let mut schema = db.schema();
    for label in ["P", "K", "Spare", "Fresh", "Src"] {
        schema = schema
            .label(label)
            .property_nullable("k", DataType::Int64)
            .property_nullable("v", t())
            .done();
    }
    schema = schema
        .label("X")
        .property_nullable("k", DataType::Int64)
        .done();
    schema = schema.edge_type("FROM", &[], &[]).done();
    for edge_type in ["R", "RK"] {
        schema = schema
            .edge_type(edge_type, &[], &[])
            .property_nullable("k", DataType::Int64)
            .property_nullable("v", t())
            .done();
    }
    schema.apply().await?;
    write(
        db,
        &[
            "CREATE CONSTRAINT p ON (n:P) ASSERT n.v IS UNIQUE",
            "CREATE CONSTRAINT k ON (n:K) ASSERT n.v IS NODE KEY",
            "CREATE CONSTRAINT r ON ()-[n:R]-() ASSERT n.v IS UNIQUE",
            "CREATE CONSTRAINT rk ON ()-[n:RK]-() ASSERT n.v IS NODE KEY",
            "CREATE (:X)",
        ],
    )
    .await
}

/// Every path gives the verdict of the constraint's definition for keys of
/// `name`'s type, at every stage of the stored row's life.
async fn one_verdict_for(name: &str) -> Result<()> {
    let kind = kinds()
        .into_iter()
        .find(|k| k.name == name)
        .expect("a kind of this name");
    let mut wrong = Vec::new();
    let mut checked = 0;
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf-8 path").to_string();
    let mut db = Uni::open(&path).build().await?;
    declare(&db, &kind.data_type).await?;
    let value = |text: &str| {
        let db = &db;
        let query = format!("RETURN {text} AS v");
        async move { scalar(db, &query).await }
    };
    let stored = value(kind.stored).await?;
    let equal = value(kind.equal).await?;
    let different = value(kind.different).await?;
    // The second edge of each type is the one the edge `SET` rewrites.
    let tx = db.session().tx().await?;
    for statement in [
        "CREATE (:P {k: 1, v: $v}), (:K {k: 1, v: $v})",
        "MATCH (x:X) CREATE (x)-[:R {k: 1, v: $v}]->(x), (x)-[:RK {k: 1, v: $v}]->(x)",
    ] {
        tx.execute_with(statement)
            .param("v", stored.clone())
            .run()
            .await?;
    }
    tx.execute("MATCH (x:X) CREATE (x)-[:R {k: 2}]->(x)")
        .await?;
    tx.commit().await?;
    for stage in STAGES {
        match stage {
            "flushed" => db.flush().await?,
            "compacted" => write(&db, &["VACUUM"]).await?,
            "reopened" => {
                db.shutdown().await?;
                db = Uni::open(&path).build().await?;
            }
            _ => {}
        }
        let Value::Int(x) = scalar(&db, "MATCH (x:X) RETURN id(x)").await? else {
            anyhow::bail!("id")
        };
        let x = Vid::new(x as u64);
        for row in ROWS {
            let v = match row {
                Row::Absent => None,
                Row::Null => Some(&Value::Null),
                Row::Equal => Some(&equal),
                Row::Different => Some(&different),
            };
            for (owner, is_edge, node_key) in [
                ("P", false, false),
                ("K", false, true),
                ("R", true, false),
                ("RK", true, true),
            ] {
                let want = match row {
                    Row::Absent | Row::Null => !node_key,
                    Row::Equal => false,
                    Row::Different => true,
                };
                let paths: &[&str] = if is_edge { &EDGE_PATHS } else { &VERTEX_PATHS };
                let mut verdicts = Vec::new();
                for path in paths {
                    // There is no second `RK` edge to rewrite.
                    if owner == "RK" && *path == "SET" {
                        continue;
                    }
                    let got = if is_edge {
                        edge(&db, path, owner, v, x).await?
                    } else {
                        vertex(&db, path, owner, v).await?
                    };
                    verdicts.push((*path, got));
                }
                verdicts.push(("DERIVE", derive(&db, owner, is_edge, v).await?));
                checked += verdicts.len();
                for (path, got) in verdicts {
                    if got != want {
                        wrong.push(format!(
                            "{}, {stage}, {owner}, {row:?}, {path}: {}",
                            kind.name,
                            if got { "accepted" } else { "refused" }
                        ));
                    }
                }
            }
        }
    }
    db.shutdown().await?;
    assert!(checked > 400, "only {checked} verdicts");
    assert!(
        wrong.is_empty(),
        "{} of {checked} verdicts wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// One test a key type, so that they run side by side.
macro_rules! one_verdict {
    ($($test:ident => $kind:literal),* $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn $test() -> Result<()> {
                one_verdict_for($kind).await
            }
        )*

        /// Every kind has its test.
        #[test]
        fn every_kind_is_tested() {
            let kinds: Vec<_> = kinds().iter().map(|k| k.name).collect();
            assert_eq!(kinds, [$($kind),*]);
        }
    };
}

one_verdict! {
    every_write_path_gives_one_verdict_for_string => "string",
    every_write_path_gives_one_verdict_for_int => "int",
    every_write_path_gives_one_verdict_for_float => "float",
    every_write_path_gives_one_verdict_for_bool => "bool",
    every_write_path_gives_one_verdict_for_date => "date",
    every_write_path_gives_one_verdict_for_datetime => "datetime",
    every_write_path_gives_one_verdict_for_list => "list",
    every_write_path_gives_one_verdict_for_any => "any",
}

/// EXISTS and CHECK, which a row breaks by itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_write_path_checks_a_row_alike() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(
        &db,
        &[
            "CREATE LABEL E (k INT, v INT)",
            "CREATE LABEL C (k INT, v INT)",
            "CREATE LABEL Spare (k INT, v INT)",
            "CREATE LABEL Fresh (k INT, v INT)",
            "CREATE LABEL Src (k INT, v INT)",
            "CREATE LABEL X (k INT)",
            "CREATE EDGE TYPE RE (k INT, v INT) FROM X TO X",
            "CREATE EDGE TYPE RC (k INT, v INT) FROM X TO X",
            "CREATE CONSTRAINT e ON (n:E) ASSERT EXISTS(n.v)",
            "CREATE CONSTRAINT c ON (n:C) ASSERT n.v >= 18",
            "CREATE CONSTRAINT re ON ()-[n:RE]-() ASSERT EXISTS(n.v)",
            "CREATE CONSTRAINT rc ON ()-[n:RC]-() ASSERT n.v >= 18",
            "CREATE (:X)",
            "MATCH (x:X) CREATE (x)-[:RC {k: 2}]->(x), (x)-[:RE {k: 2, v: 1}]->(x)",
        ],
    )
    .await?;
    let Value::Int(x) = scalar(&db, "MATCH (x:X) RETURN id(x)").await? else {
        anyhow::bail!("id")
    };
    let x = Vid::new(x as u64);
    let mut wrong = Vec::new();
    for (owner, exists) in [("E", true), ("C", false), ("RE", true), ("RC", false)] {
        for (v, want) in [
            (None, !exists),
            (Some(Value::Null), !exists),
            (Some(Value::Int(3)), exists),
            (Some(Value::Int(20)), true),
        ] {
            let is_edge = owner.starts_with('R');
            let mut verdicts = vec![(
                "DERIVE",
                if is_edge {
                    // `X` endpoints are declared, and the rule's are not.
                    want
                } else {
                    derive(&db, owner, false, v.as_ref()).await?
                },
            )];
            if is_edge {
                for path in EDGE_PATHS {
                    verdicts.push((path, edge(&db, path, owner, v.as_ref(), x).await?));
                }
            } else {
                for path in VERTEX_PATHS {
                    // A null in a MERGE pattern is refused as such.
                    if path != "MERGE" || !v.as_ref().is_some_and(Value::is_null) {
                        verdicts.push((path, vertex(&db, path, owner, v.as_ref()).await?));
                    }
                }
            }
            for (path, got) in verdicts {
                if got != want {
                    wrong.push(format!("{owner} {v:?}, {path}: accepted {got}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
