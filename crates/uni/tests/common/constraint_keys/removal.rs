// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A property that was removed is absent: it holds no key, collides with
//! nothing and passes a CHECK, but NODE KEY and EXISTS refuse it.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_db::{PromotePattern, Uni, Value};

use super::{rows, scalar, write};

async fn db() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    write(
        &db,
        &[
            "CREATE LABEL N (id INT, k STRING, age INT)",
            "CREATE EDGE TYPE R (id INT, k STRING, age INT) FROM N TO N",
            "CREATE CONSTRAINT nk ON (n:N) ASSERT n.k IS UNIQUE",
            "CREATE CONSTRAINT nage ON (n:N) ASSERT n.age >= 18",
            "CREATE CONSTRAINT rk ON ()-[r:R]-() ASSERT r.k IS UNIQUE",
            "CREATE CONSTRAINT rage ON ()-[r:R]-() ASSERT r.age >= 18",
            "CREATE (:N {id: 0})",
        ],
    )
    .await?;
    Ok(db)
}

const VERTEX: (&str, &str) = (
    "CREATE (:N {id: $i, k: 'a', age: 20})",
    "MATCH (x:N {id: $i})",
);
const EDGE: (&str, &str) = (
    "MATCH (n:N {id: 0}) CREATE (n)-[:R {id: $i, k: 'a', age: 20}]->(n)",
    "MATCH (:N)-[x:R {id: $i}]->(:N)",
);

/// Every way to remove a key frees it, at once and at commit.
#[tokio::test]
async fn a_removed_key_is_free() -> Result<()> {
    let mut wrong = Vec::new();
    for (kind, (create, find)) in [("vertex", VERTEX), ("edge", EDGE)] {
        for remove in [
            "REMOVE x.k",
            "SET x.k = null",
            "SET x += {k: null}",
            "SET x = {id: $i, age: 20}",
        ] {
            for flushed in [false, true] {
                let db = db().await?;
                let at = |s: &str, i: i64| s.replace("$i", &i.to_string());
                write(&db, &[&at(create, 1)]).await?;
                if flushed {
                    db.flush().await?;
                }
                write(&db, &[&at(&format!("{find} {remove}"), 1)]).await?;
                if let Err(e) = write(&db, &[&at(create, 2)]).await {
                    wrong.push(format!("{kind}, {remove}, flushed {flushed}: {e}"));
                    continue;
                }
                // Two entities without the key do not collide.
                if let Err(e) = write(&db, &[&at(&format!("{find} {remove}"), 2)]).await {
                    wrong.push(format!("{kind}, {remove} twice, flushed {flushed}: {e}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Removing a property a CHECK names passes, as its absence does.
#[tokio::test]
async fn a_removed_property_passes_check() -> Result<()> {
    let mut wrong = Vec::new();
    for (kind, (create, find)) in [("vertex", VERTEX), ("edge", EDGE)] {
        for remove in ["REMOVE x.age", "SET x.age = null"] {
            let db = db().await?;
            write(&db, &[&create.replace("$i", "1")]).await?;
            let statement = format!("{find} {remove}").replace("$i", "1");
            if let Err(e) = write(&db, &[&statement]).await {
                wrong.push(format!("{kind}, {remove}: {e}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Promote recognises a primary vertex that is committed but not flushed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_finds_an_unflushed_ext_id_twin() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(&db, &["CREATE LABEL P (k INT)", "CREATE (:P {k: 0})"]).await?;
    db.flush().await?;
    let twin = "CREATE (:P {k: 1, ext_id: 'e1'})";
    let fork = db.session().fork("f").await?;
    let tx = fork.tx().await?;
    tx.execute(twin).await?;
    tx.commit().await?;
    drop(fork);
    write(&db, &[twin]).await?;
    let report = db
        .promote_from_fork("f", &[PromotePattern::label("P")])
        .await?;
    assert_eq!(
        (
            report.vertices_inserted,
            scalar(&db, "MATCH (p:P {k: 1}) RETURN count(p)").await?
        ),
        (0, Value::Int(1)),
        "(inserted, vertices with the ext_id); {report:?}"
    );
    Ok(())
}

/// Promoting an edit removes what the fork removed, also from a primary row that
/// is not flushed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn promote_removes_a_property_from_an_unflushed_row() -> Result<()> {
    use uni_db::api::fork_diff::PromoteOptions;
    let db = Uni::in_memory().build().await?;
    write(
        &db,
        &[
            "CREATE LABEL P (k INT, a INT, b INT)",
            "CREATE (:P {k: 1, a: 1, b: 1, ext_id: 'e1'})",
        ],
    )
    .await?;
    let fork = db.session().fork("f").await?;
    let tx = fork.tx().await?;
    tx.execute("MATCH (p:P) REMOVE p.a").await?;
    tx.commit().await?;
    drop(fork);
    write(&db, &["MATCH (p:P) SET p.b = 2"]).await?;
    db.promote_from_fork_with_options(
        "f",
        &[PromotePattern::label("P")],
        &PromoteOptions::with_upsert(),
    )
    .await?;
    let got = rows(&db, "MATCH (p:P) RETURN p.a, p.b").await?;
    assert_eq!(
        got,
        [[Value::Null, Value::Int(1)]],
        "the fork's row replaces primary's"
    );
    Ok(())
}

/// Explicit nulls in a batch collide with nothing; NODE KEY refuses them.
#[tokio::test]
async fn nulls_in_a_batch() -> Result<()> {
    let db = db().await?;
    let null = || HashMap::from([("k".to_string(), Value::Null)]);
    let tx = db.session().tx().await?;
    tx.bulk_insert_vertices("N", vec![null(), null()]).await?;
    tx.commit().await?;
    write(&db, &["CREATE (:N {k: null}), (:N {k: null})"]).await?;
    write(
        &db,
        &[
            "CREATE LABEL K (k STRING)",
            "CREATE CONSTRAINT kk ON (n:K) ASSERT n.k IS NODE KEY",
        ],
    )
    .await?;
    let tx = db.session().tx().await?;
    tx.bulk_insert_vertices("K", vec![null()])
        .await
        .expect_err("NODE KEY refuses null");
    Ok(())
}
