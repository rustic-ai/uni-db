// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The write clauses evaluate expressions one row at a time, reads by columns.
//! Both must give one answer, and neither may answer for a failure.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::Result;
use uni_db::{Uni, UniError, Value};

/// A null key selects nothing from a map, a node or a relationship.
#[tokio::test]
async fn a_null_key_selects_null_in_writes_as_in_reads() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:S {a: 1})-[:R {b: 2}]->(:T)").await?;
    tx.commit().await?;
    let map = Value::Map(HashMap::from([("a".to_string(), Value::Int(1))]));
    let mut wrong = Vec::new();
    for expr in [
        "$m[null]",
        "$m[$k]",
        "{a: 1}[null]",
        "s[null]",
        "r[null]",
        "$l[null]",
        "$m['absent']",
        "$m['a']",
    ] {
        let session = db.session();
        let read = session
            .query_with(&format!(
                "MATCH (s:S)-[r:R]->() RETURN coalesce({expr}, 'null') AS v"
            ))
            .param("m", map.clone())
            .param("l", Value::List(vec![Value::Int(1)]))
            .param("k", Value::Null)
            .fetch_all()
            .await
            .map(|r| r.rows()[0].values()[0].clone())
            .map_err(|e| e.to_string());
        for write in [
            format!(
                "MATCH (s:S)-[r:R]->() CREATE (o:Out) SET o.v = coalesce({expr}, 'null') RETURN o.v AS v"
            ),
            format!(
                "MATCH (s:S)-[r:R]->() CREATE (o:Out {{v: coalesce({expr}, 'null')}}) RETURN o.v AS v"
            ),
        ] {
            let tx = session.tx().await?;
            let written = tx
                .execute_with(&write)
                .param("m", map.clone())
                .param("l", Value::List(vec![Value::Int(1)]))
                .param("k", Value::Null)
                .run()
                .await
                .map(|_| ())
                .map_err(|e| e.to_string());
            let written = match written {
                Ok(()) => tx
                    .query("MATCH (o:Out) RETURN o.v AS v")
                    .await
                    .map(|r| r.rows()[0].values()[0].clone())
                    .map_err(|e| e.to_string()),
                Err(e) => Err(e),
            };
            tx.rollback();
            if written != read || read.is_err() {
                wrong.push(format!("{expr}: read {read:?}, {write}: {written:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A subquery that fails is an error in a write clause, not "nothing found".
#[tokio::test]
async fn a_failed_exists_in_a_write_clause_is_an_error() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:S {a: 1})").await?;
    tx.commit().await?;
    let tx = db.session().tx().await?;
    let outcome = tx
        .execute("MATCH (s:S) CREATE (:Out {v: EXISTS { MATCH (x:S) WHERE x.a / 0 = 1 RETURN x }})")
        .await
        .map(|_| ());
    let rows = tx.query("MATCH (o:Out) RETURN o.v").await;
    assert!(
        outcome.is_err() && !matches!(outcome, Err(UniError::Internal(_))),
        "{outcome:?}, stored {:?}",
        rows.map(|r| r
            .rows()
            .iter()
            .map(|r| r.values().to_vec())
            .collect::<Vec<_>>())
    );
    Ok(())
}
