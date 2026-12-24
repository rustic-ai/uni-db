// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Rules that meet in one statement: a policy's walk and the deadline of the
//! statement, elements and null keys, and a batch that deletes what another
//! transaction is attaching to.

// Rust guideline compliant

use std::collections::HashMap;
use std::fmt::Write as _;
use std::time::{Duration, Instant};

use anyhow::Result;
use uni_common::core::id::Vid;
use uni_db::{Uni, UniError, Value};

use super::authz_declared_owner::{as_user, store};

/// Judging a statement and planning it walk the same clauses. Both are part
/// of the time the statement has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_judged_statement_stops_at_its_timeout() -> Result<()> {
    let (db, _dir) = store().await?;
    let mut chain = "MATCH (d:Doc) ".to_owned();
    for i in 0..1200 {
        write!(chain, "OPTIONAL MATCH (d)-[r{i}:L]->(m{i}:Doc) ")?;
    }
    chain.push_str("RETURN d.t AS t");
    let mut dropped = "MATCH (d:Doc) ".to_owned();
    for i in 0..1200 {
        write!(
            dropped,
            "WITH d, {i} AS x{i} WHERE EXISTS {{ MATCH (d)-[:L]->(:Doc) }} OR true "
        )?;
    }
    dropped.push_str("RETURN d.t AS t");
    let sum = format!("MATCH (d:Doc) RETURN {} AS n", vec!["1"; 1500].join(" + "));
    for (what, statement) in [("chain", chain), ("dropped", dropped), ("sum", sum)] {
        for user in ["owner", "barred"] {
            let start = Instant::now();
            let answer = tokio::time::timeout(
                Duration::from_secs(60),
                as_user(&db, user)
                    .query_with(&statement)
                    .timeout(Duration::from_secs(1))
                    .fetch_all(),
            )
            .await;
            let took = start.elapsed();
            assert!(
                took < Duration::from_secs(15),
                "{what} as {user} ran {took:?}"
            );
            match answer.expect("finished") {
                Ok(_) => {}
                Err(e) => assert!(matches!(e, UniError::Timeout { .. }), "{what}: {e}"),
            }
        }
    }
    Ok(())
}

/// A write clause reads by a key as a read does: from a node, from a map that
/// is spelled like one, from a node passed as a parameter, and by null.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn keys_select_alike_in_reads_and_writes() -> Result<()> {
    let db = Uni::temporary().build().await?;
    db.session().run("CREATE (:Doc {t: 'a', u: 5})").await?;
    let node = db.session().query("MATCH (d:Doc) RETURN d").await?.rows()[0].values()[0].clone();
    assert!(matches!(node, Value::Node(_)), "{node:?}");
    let mut wrong = Vec::new();
    for base in [
        "d",
        "$n",
        "m",
        "properties(d)",
        "{_vid: 0, _labels: ['Doc'], t: 'b'}",
        "{t: 'c'}",
    ] {
        for key in ["null", "'t'", "'u'", "'_vid'", "'none'", "k", "$none"] {
            let source = "MATCH (d:Doc) WITH d, 't' AS k, {_vid: 0, _labels: ['Doc'], t: 'm'} AS m";
            let expression = format!("{base}[{key}]");
            let params = HashMap::from([
                ("n".to_owned(), node.clone()),
                ("none".to_owned(), Value::Null),
            ]);
            let read = {
                let session = db.session();
                let mut q = session.query_with(&format!("{source} RETURN {expression} AS v"));
                for (name, value) in &params {
                    q = q.param(name, value.clone());
                }
                q.fetch_all().await?.rows()[0].values()[0].clone()
            };
            for write in [
                format!("{source} CREATE (o:Out {{v: {expression}}}) RETURN o.v AS v"),
                format!("{source} CREATE (o:Out) SET o.v = {expression} RETURN o.v AS v"),
                format!("{source} CREATE (o:Out) SET o += {{v: {expression}}} RETURN o.v AS v"),
            ] {
                let tx = db.session().tx().await?;
                let mut q = tx.query_with(&write);
                for (name, value) in &params {
                    q = q.param(name, value.clone());
                }
                let written = q.fetch_all().await?.rows()[0].values()[0].clone();
                tx.rollback();
                if written != read {
                    wrong.push(format!("{write}: {written:?}, read {read:?}"));
                }
            }
            if key == "null" && read != Value::Null {
                wrong.push(format!("{expression} is {read:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// A batch of `uni.periodic.iterate` matches the nodes of its rows again and
/// deletes them. An edge another transaction was adding to one must not
/// commit after that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_delete_conflicts_with_an_edge_being_added() -> Result<()> {
    for by_ids in [false, true] {
        let db = Uni::temporary().build().await?;
        db.schema()
            .label("P")
            .property_nullable("k", uni_db::DataType::Int64)
            .edge_type("E", &["P"], &["P"])
            .apply()
            .await?;
        db.session()
            .run("UNWIND range(1, 6) AS k CREATE (:P {k: k})")
            .await?;
        let adding = db.session().tx().await?;
        if by_ids {
            let ids = adding
                .query("MATCH (p:P) WHERE p.k <= 2 RETURN id(p) AS i ORDER BY p.k")
                .await?;
            let id = |row: usize| -> Result<Vid> {
                Ok(Vid::from(ids.rows()[row].get::<i64>("i")? as u64))
            };
            adding
                .bulk_insert_edges("E", vec![(id(0)?, id(1)?, HashMap::new())])
                .await?;
        } else {
            adding
                .execute("MATCH (a:P {k: 1}), (b:P {k: 2}) CREATE (a)-[:E]->(b)")
                .await?;
        }
        db.session()
            .run(
                "CALL uni.periodic.iterate('MATCH (p:P) WHERE p.k > 1 RETURN p', \
                 'DETACH DELETE p', '{\"batchSize\": 2}') YIELD batches RETURN batches",
            )
            .await?;
        let committed = adding.commit().await;
        assert!(
            matches!(committed, Err(UniError::SerializationConflict { .. })),
            "by ids {by_ids}: {committed:?}"
        );
        let left = db
            .session()
            .query("MATCH (p:P) OPTIONAL MATCH (p)-[e]-() RETURN count(p) AS p, count(e) AS e")
            .await?;
        assert_eq!(left.rows()[0].get::<i64>("p")?, 1);
        assert_eq!(left.rows()[0].get::<i64>("e")?, 0);
    }
    Ok(())
}
