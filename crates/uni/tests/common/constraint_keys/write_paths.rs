// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! UNIQUE, NODE KEY and `ext_id` hold on every write path, wherever the first
//! holder of the key is.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_common::core::id::Vid;
use uni_common::core::schema::ConstraintTarget;
use uni_db::api::bulk::EdgeData;
use uni_db::{DataType, PromotePattern, Uni, Value};

use super::{rows, scalar, unique, verdict, write};

/// an edge UNIQUE constraint holds once compaction merged the edges.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn edge_unique_holds_after_compaction_and_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().expect("utf-8 path").to_string();
    let mut db = Uni::open(&path).build().await?;
    db.schema()
        .label("N")
        .property("k", DataType::Int64)
        .edge_type("R", &["N"], &["N"])
        .property("id", DataType::String)
        .apply()
        .await?;
    write(
        &db,
        &[
            "CREATE CONSTRAINT rid ON ()-[r:R]-() ASSERT r.id IS UNIQUE",
            "CREATE (:N {k: 1}), (:N {k: 2})",
        ],
    )
    .await?;
    let edge = "MATCH (a:N {k: 1}), (b:N {k: 2}) CREATE (a)-[:R {id: 'dup'}]->(b)";
    write(&db, &[edge]).await?;
    let mut accepted = Vec::new();
    for stage in ["unflushed", "flushed", "compacted", "reopened"] {
        match stage {
            "flushed" => db.flush().await?,
            "compacted" => {
                let tx = db.session().tx().await?;
                tx.execute("VACUUM").await?;
                tx.commit().await?;
            }
            "reopened" => {
                db.shutdown().await?;
                db = Uni::open(&path).build().await?;
            }
            _ => {}
        }
        // Tried in a transaction that is rolled back, so stages stay apart.
        // The commit-time check is covered by the final write.
        let tx = db.session().tx().await?;
        if tx.execute(edge).await.is_ok() {
            accepted.push(stage);
        }
        tx.rollback();
    }
    let committed = write(&db, &[edge]).await.is_ok();
    let edges = scalar(&db, "MATCH ()-[r:R {id: 'dup'}]->() RETURN count(r)").await?;
    assert_eq!(
        (accepted, committed, edges),
        (Vec::<&str>::new(), false, Value::Int(1)),
        "(stages that accepted the duplicate, committed at the end, edges with the key)"
    );
    Ok(())
}

/// a UNIQUE key of any storable type refuses a duplicate, wherever the
/// first holder is and whichever path writes the second.
#[tokio::test]
async fn unique_holds_for_every_storable_type_on_every_path() -> Result<()> {
    let types: [(&str, DataType, Value); 6] = [
        (
            "string (control)",
            DataType::String,
            Value::String("a".into()),
        ),
        ("date", DataType::Date, Value::Null),
        ("datetime", DataType::DateTime, Value::Null),
        ("time", DataType::Time, Value::Null),
        ("bytes", DataType::Bytes, Value::Bytes(vec![1, 2, 3])),
        (
            "list",
            DataType::List(Box::new(DataType::Int64)),
            Value::List(vec![Value::Int(1), Value::Int(2)]),
        ),
    ];
    let mut wrong = Vec::new();
    for (name, dt, value) in types {
        let db = Uni::in_memory().build().await?;
        db.schema()
            .label("P")
            .property("v", dt.clone())
            .label("X")
            .edge_type("E", &["X"], &["X"])
            .property("v", dt)
            .apply()
            .await?;
        db.schema_manager()
            .add_constraint(unique("pv", ConstraintTarget::Label("P".into())))?;
        db.schema_manager()
            .add_constraint(unique("ev", ConstraintTarget::EdgeType("E".into())))?;
        let value = match name {
            "date" => scalar(&db, "RETURN date('2020-01-01')").await?,
            "datetime" => scalar(&db, "RETURN datetime('2020-01-01T00:00:00Z')").await?,
            "time" => scalar(&db, "RETURN time('10:00:00Z')").await?,
            _ => value,
        };
        write(&db, &["CREATE (:X)"]).await?;
        let Value::Int(x) = scalar(&db, "MATCH (x:X) RETURN id(x)").await? else {
            anyhow::bail!("id")
        };
        let x = Vid::new(x as u64);
        let props = || HashMap::from([("v".to_string(), value.clone())]);
        let vertex = "CREATE (:P {v: $v})";
        let edge = "MATCH (x:X) CREATE (x)-[:E {v: $v}]->(x)";
        let tx = db.session().tx().await?;
        tx.execute_with(vertex)
            .param("v", value.clone())
            .run()
            .await?;
        tx.execute_with(edge)
            .param("v", value.clone())
            .run()
            .await?;
        tx.commit().await?;
        for flushed in [false, true] {
            if flushed {
                db.flush().await?;
            }
            for path in [
                "cypher vertex",
                "cypher edge",
                "tx bulk vertex",
                "bulk vertex",
                "bulk edge",
            ] {
                let tx = db.session().tx().await?;
                let accepted = match path {
                    "cypher vertex" => verdict(
                        tx.execute_with(vertex)
                            .param("v", value.clone())
                            .run()
                            .await,
                    )?,
                    "cypher edge" => {
                        verdict(tx.execute_with(edge).param("v", value.clone()).run().await)?
                    }
                    "tx bulk vertex" => verdict(tx.bulk_insert_vertices("P", vec![props()]).await)?,
                    "bulk vertex" => {
                        let mut b = tx.bulk_writer().build()?;
                        let ok = verdict(b.insert_vertices("P", vec![props()]).await)?;
                        b.abort().await?;
                        ok
                    }
                    _ => {
                        let mut b = tx.bulk_writer().build()?;
                        let ok = verdict(
                            b.insert_edges("E", vec![EdgeData::new(x, x, props())])
                                .await,
                        )?;
                        b.abort().await?;
                        ok
                    }
                };
                tx.rollback();
                if accepted {
                    wrong.push(format!(
                        "{name}, {path}, holder {}",
                        if flushed { "flushed" } else { "unflushed" }
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "duplicates accepted:\n{}",
        wrong.join("\n")
    );
    Ok(())
}

/// a batch insert is refused only for its own label's keys, compared
/// by value.
#[tokio::test]
async fn batch_insert_compares_keys_of_its_own_label_by_value() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Person")
        .property("v", DataType::String)
        .label("Company")
        .property("v", DataType::String)
        .label("Vec")
        .property("v", DataType::Vector { dimensions: 2 })
        .apply()
        .await?;
    for label in ["Person", "Vec"] {
        db.schema_manager()
            .add_constraint(unique(label, ConstraintTarget::Label(label.into())))?;
    }
    write(&db, &["CREATE (:Company {v: 'x'})"]).await?;
    let one = |v: Value| HashMap::from([("v".to_string(), v)]);
    let mut wrong = Vec::new();
    let tx = db.session().tx().await?;
    if let Err(e) = tx
        .bulk_insert_vertices("Person", vec![one(Value::String("x".into()))])
        .await
    {
        wrong.push(format!("held by an unflushed :Company: {e}"));
    }
    tx.rollback();
    let tx = db.session().tx().await?;
    let vector = |a: f32| one(Value::Vector(vec![a, 0.0].into()));
    if let Err(e) = tx
        .bulk_insert_vertices("Vec", vec![vector(1.0), vector(2.0)])
        .await
    {
        wrong.push(format!("two different vectors: {e}"));
    }
    tx.rollback();
    // The row path accepts the same.
    write(&db, &["CREATE (:Person {v: 'x'})"]).await?;
    assert!(wrong.is_empty(), "false refusals:\n{}", wrong.join("\n"));
    Ok(())
}

/// `ext_id` is unique across a bulk load and what the database holds.
#[tokio::test]
async fn bulk_load_checks_ext_id() -> Result<()> {
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        for within in [false, true] {
            let db = Uni::in_memory().build().await?;
            db.schema()
                .label("P")
                .property("k", DataType::Int64)
                .apply()
                .await?;
            write(&db, &["CREATE (:P {k: 1, ext_id: 'e1'})"]).await?;
            write(&db, &["CREATE (:P {k: 1, ext_id: 'e1'})"])
                .await
                .expect_err("control: the row path refuses it");
            if flushed {
                db.flush().await?;
            }
            let row = |k: i64, id: &str| {
                HashMap::from([
                    ("k".to_string(), Value::Int(k)),
                    ("ext_id".to_string(), Value::String(id.to_string())),
                ])
            };
            let load = if within {
                vec![row(2, "e2"), row(3, "e2")]
            } else {
                vec![row(2, "e1")]
            };
            let tx = db.session().tx().await?;
            let mut bulk = tx.bulk_writer().build()?;
            let loaded = match bulk.insert_vertices("P", load).await {
                Ok(_) => bulk.commit().await.map(|_| ()),
                Err(e) => Err(e),
            };
            if loaded.is_ok() {
                let found = rows(
                    &db,
                    "MATCH (p:P) RETURN p.ext_id, count(*) ORDER BY p.ext_id",
                )
                .await?;
                wrong.push(format!(
                    "{}, holder flushed {flushed}: {found:?}",
                    if within {
                        "twice in the load"
                    } else {
                        "held already"
                    }
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "duplicate ext_ids accepted:\n{}",
        wrong.join("\n")
    );
    Ok(())
}

/// a unique key an edge gave up is free, flushed or not.
#[tokio::test]
async fn an_edge_key_given_up_by_a_set_is_free() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property("k", DataType::Int64)
        .edge_type("R", &["N"], &["N"])
        .property("k", DataType::String)
        .apply()
        .await?;
    write(
        &db,
        &[
            "CREATE CONSTRAINT rk ON ()-[r:R]-() ASSERT r.k IS UNIQUE",
            "CREATE (:N {k: 1}), (:N {k: 2})",
        ],
    )
    .await?;
    let edge = "MATCH (a:N {k: 1}), (b:N {k: 2}) CREATE (a)-[:R {k: 'a'}]->(b)";
    write(&db, &[edge]).await?;
    write(&db, &[edge]).await.expect_err("control: 'a' is held");
    write(&db, &["MATCH ()-[r:R]->() SET r.k = 'b'"]).await?;
    write(&db, &[edge])
        .await
        .map_err(|e| anyhow::anyhow!("'a' is free since the SET: {e}"))?;
    Ok(())
}

/// The vertex form of the same steps.
#[tokio::test]
async fn a_vertex_key_given_up_by_a_set_is_free() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(
        &db,
        &[
            "CREATE LABEL N (k STRING)",
            "CREATE CONSTRAINT nk ON (n:N) ASSERT n.k IS UNIQUE",
        ],
    )
    .await?;
    write(&db, &["CREATE (:N {k: 'a'})"]).await?;
    write(&db, &["MATCH (n:N) SET n.k = 'b'"]).await?;
    write(&db, &["CREATE (:N {k: 'a'})"]).await?;
    Ok(())
}

/// A bulk edge names two existing vertices, declared endpoints or not,
/// as on the transactional path.
#[tokio::test]
async fn bulk_edges_to_missing_vertices_are_refused() -> Result<()> {
    let mut wrong = Vec::new();
    for declared in [true, false] {
        let db = Uni::in_memory().build().await?;
        let ends: &[&str] = if declared { &["P"] } else { &[] };
        db.schema()
            .label("P")
            .property("k", DataType::Int64)
            .edge_type("E", ends, ends)
            .apply()
            .await?;
        write(&db, &["CREATE (:P {k: 1})", "CREATE (:P {k: 2})"]).await?;
        let Value::Int(live) = scalar(&db, "MATCH (n:P {k: 1}) RETURN id(n)").await? else {
            anyhow::bail!("id")
        };
        let Value::Int(gone) = scalar(&db, "MATCH (n:P {k: 2}) RETURN id(n)").await? else {
            anyhow::bail!("id")
        };
        write(&db, &["MATCH (n:P {k: 2}) DELETE n"]).await?;
        let live = Vid::new(live as u64);
        for (what, target) in [("never created", 999_999), ("deleted", gone as u64)] {
            let target = Vid::new(target);
            let tx = db.session().tx().await?;
            let transactional = match tx
                .bulk_insert_edges("E", vec![(live, target, HashMap::new())])
                .await
            {
                Ok(()) => tx.commit().await.map(|_| ()).map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            };
            let tx = db.session().tx().await?;
            let mut bulk = tx.bulk_writer().build()?;
            let loaded = match bulk
                .insert_edges("E", vec![EdgeData::new(live, target, HashMap::new())])
                .await
            {
                Ok(_) => bulk.commit().await.map(|_| ()).map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            };
            eprintln!(
                "declared {declared}, {what}: tx {:?}, bulk {loaded:?}",
                transactional
            );
            if transactional.is_ok() {
                wrong.push(format!("declared {declared}, {what}: transaction accepted"));
            }
            if loaded.is_ok() {
                let edges = scalar(&db, "MATCH ()-[r:E]->() RETURN count(r)").await;
                wrong.push(format!(
                    "declared {declared}, {what}: bulk accepted (transaction refused: {}), edges now {edges:?}",
                    transactional.is_err()
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
