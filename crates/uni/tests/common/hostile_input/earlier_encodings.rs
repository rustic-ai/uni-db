// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Nested values written by 6.0.0 are the values they were.
//!
//! 7.0.0 changed the stored form of a value nested four levels or more. The
//! fixture is a database 6.0.0 wrote: seven `(:N {id, v, u})`, where `v` nests
//! 8 levels and holds 1 or 2, `u` nests 6 and is unique, and a relationship
//! `(0)-[:E {v}]->(1)`. The seventh vertex is in the write-ahead log only.

// Rust guideline compliant

use std::collections::HashMap;
use std::process::Command;

use anyhow::Result;
use uni_db::api::fork_diff::PromotePattern;
use uni_db::{Session, Uni, Value};

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/nested_values_6_0_0.tar.gz"
);

/// `leaf` under `depth` levels, maps and lists in turn from the inside.
fn nested(depth: usize, leaf: i64) -> Value {
    (0..depth).fold(Value::Int(leaf), |v, i| {
        if i % 2 == 0 {
            Value::Map(HashMap::from([("k".to_owned(), v)]))
        } else {
            Value::List(vec![v])
        }
    })
}

async fn open() -> Result<(Uni, tempfile::TempDir)> {
    let dir = tempfile::tempdir()?;
    let unpacked = Command::new("tar")
        .args(["-xzf", FIXTURE, "-C"])
        .arg(dir.path())
        .status()?;
    anyhow::ensure!(unpacked.success(), "tar: {unpacked}");
    let path = dir.path().join("store6");
    let db = Uni::open(path.to_string_lossy()).build().await?;
    Ok((db, dir))
}

async fn count(session: &Session, query: &str) -> Result<i64> {
    let rows = session.query(query).await?;
    Ok(rows.rows()[0].get::<i64>("c")?)
}

async fn create(db: &Uni, id: i64, v: Value, u: Value) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute_with("CREATE (:N {id: $id, v: $v, u: $u})")
        .param("id", id)
        .param("v", v)
        .param("u", u)
        .run()
        .await?;
    tx.commit().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nested_value_of_6_0_0_equals_the_same_value_written_now() -> Result<()> {
    let (db, _dir) = open().await?;
    let session = db.session();
    // Rows 10 and 11 repeat the two values of `v`.
    for i in 0..2 {
        create(&db, 10 + i, nested(8, 1 + i), nested(6, 100 + i)).await?;
    }
    let tx = db.session().tx().await?;
    tx.execute_with("MATCH (a:N {id: 1}), (b:N {id: 0}) CREATE (a)-[:E {v: $v}]->(b)")
        .param("v", nested(8, 1))
        .run()
        .await?;
    tx.commit().await?;

    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        let rows = session
            .query("MATCH (n:N) RETURN n.v AS v, n.u AS u ORDER BY n.id")
            .await?;
        assert_eq!(rows.rows().len(), 9, "flushed={flushed}");
        for (i, row) in rows.rows()[..7].iter().enumerate() {
            let i = i as i64;
            assert_eq!(row.value("v"), Some(&nested(8, 1 + i % 2)), "row {i}");
            assert_eq!(row.value("u"), Some(&nested(6, i)), "row {i}");
        }
        // Ids 0, 2, 4, 6 and 10 hold the one value; 1, 3, 5 and 11 the other.
        for (what, wanted, query) in [
            (
                "grouping",
                2,
                "MATCH (n:N) WITH n.v AS v, count(*) AS m RETURN count(*) AS c",
            ),
            (
                "group size",
                5,
                "MATCH (n:N) WITH n.v AS v, count(*) AS m RETURN max(m) AS c",
            ),
            (
                "DISTINCT",
                2,
                "MATCH (n:N) WITH DISTINCT n.v AS v RETURN count(*) AS c",
            ),
            (
                "count(DISTINCT)",
                2,
                "MATCH (n:N) RETURN count(DISTINCT n.v) AS c",
            ),
            (
                "collect(DISTINCT)",
                2,
                "MATCH (n:N) RETURN size(collect(DISTINCT n.v)) AS c",
            ),
            (
                "grouping by a map of it",
                2,
                "MATCH (n:N) WITH DISTINCT {x: n.v} AS v RETURN count(*) AS c",
            ),
            (
                "join",
                41,
                "MATCH (a:N), (b:N) WHERE a.v = b.v RETURN count(*) AS c",
            ),
            (
                "EXISTS",
                9,
                "MATCH (a:N) WHERE EXISTS { MATCH (b:N) WHERE b.v = a.v AND b.id >= 10 } \
                 RETURN count(*) AS c",
            ),
            (
                "COUNT subquery",
                5,
                "MATCH (a:N {id: 10}) RETURN COUNT { MATCH (b:N) WHERE b.v = a.v } AS c",
            ),
            (
                "UNION",
                2,
                "CALL { MATCH (n:N) WHERE n.id < 10 RETURN n.v AS v \
                 UNION MATCH (n:N) WHERE n.id >= 10 RETURN n.v AS v } RETURN count(*) AS c",
            ),
            (
                "PARTITION BY",
                5,
                "MATCH (n:N) WITH row_number() OVER (PARTITION BY n.v ORDER BY n.id) AS r \
                 RETURN max(r) AS c",
            ),
            (
                "relationship property",
                1,
                "MATCH ()-[e:E]->() WITH DISTINCT e.v AS v RETURN count(*) AS c",
            ),
            (
                "whole entity",
                1,
                "MATCH ()-[e:E]->() WITH DISTINCT properties(e) AS v RETURN count(*) AS c",
            ),
        ] {
            assert_eq!(
                count(&session, query).await?,
                wanted,
                "{what}, flushed={flushed}"
            );
        }
        let found = session
            .query_with("MATCH (n:N) WHERE n.v = $v RETURN count(n) AS c")
            .param("v", nested(8, 1))
            .fetch_all()
            .await?;
        assert_eq!(found.rows()[0].get::<i64>("c")?, 5, "flushed={flushed}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_unique_key_of_6_0_0_still_refuses_its_value() -> Result<()> {
    let (db, _dir) = open().await?;
    // Id 0 is in storage, id 6 in the write-ahead log.
    for taken in [0, 6] {
        let e = create(&db, 20, nested(8, 1), nested(6, taken))
            .await
            .expect_err("a duplicate of a stored key");
        assert!(e.to_string().contains("onstraint"), "{taken}: {e}");
    }
    create(&db, 21, nested(8, 1), nested(6, 21)).await?;
    // A key written now, and one of 6.0.0 once it is flushed again.
    db.flush().await?;
    for taken in [6, 21] {
        assert!(
            create(&db, 22, nested(8, 1), nested(6, taken))
                .await
                .is_err(),
            "{taken}"
        );
    }
    // MERGE finds the stored vertex.
    let tx = db.session().tx().await?;
    tx.execute_with("MERGE (n:N {u: $u}) ON CREATE SET n.id = 99")
        .param("u", nested(6, 3))
        .run()
        .await?;
    tx.commit().await?;
    let c = count(
        &db.session(),
        "MATCH (n:N) WHERE n.id = 99 RETURN count(n) AS c",
    )
    .await?;
    assert_eq!(c, 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_content_uid_of_6_0_0_is_the_same_now() -> Result<()> {
    let (db, _dir) = open().await?;
    {
        let fork = db.session().fork("f").await?;
        // Rewrites one of 6.0.0's rows with the value it has.
        let tx = fork.tx().await?;
        tx.execute_with("MATCH (n:N {id: 2}) SET n.v = $v")
            .param("v", nested(8, 1))
            .run()
            .await?;
        tx.execute_with("CREATE (:N {id: 30, v: $v, u: $u})")
            .param("v", nested(8, 2))
            .param("u", nested(6, 30))
            .run()
            .await?;
        tx.commit().await?;
    }
    let report = db
        .promote_from_fork("f", &[PromotePattern::label("N")])
        .await?;
    assert_eq!(report.vertices_inserted, 1, "{report:?}");
    assert_eq!(report.vertices_skipped_uid_conflict, 7, "{report:?}");
    Ok(())
}
