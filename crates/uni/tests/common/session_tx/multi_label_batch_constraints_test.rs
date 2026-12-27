// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The batch vertex path holds a row to every label it carries.
//!
//! `bulk_insert_vertices_labeled(&["A", "B"], ..)` checked NOT NULL, UNIQUE,
//! NODE KEY, EXISTS and CHECK against the first label only, so the same row
//! was refused with `&["B", "A"]` and accepted with `&["A", "B"]`. The per-row
//! path (Cypher `CREATE (:A:B ..)`) already checked every label; both are held
//! to the same contract here, in both label orders.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(multi_label_batch)'

// Rust guideline compliant

use anyhow::Result;
use uni_common::{Properties, Value};
use uni_db::{Session, Uni, UniError};

/// `A (a STRING)` and `B (req INT NOT NULL, key STRING UNIQUE)`.
async fn setup() -> Result<(Uni, Session)> {
    let db = Uni::in_memory().build().await?;
    let s = db.session();
    let tx = s.tx().await?;
    tx.execute("CREATE LABEL A (a STRING)").await?;
    tx.execute("CREATE LABEL B (req INT NOT NULL, key STRING UNIQUE)")
        .await?;
    tx.commit().await?;
    Ok((db, s))
}

fn props(pairs: &[(&str, Value)]) -> Properties {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect()
}

async fn bulk(
    s: &Session,
    labels: &[&str],
    rows: Vec<Properties>,
) -> std::result::Result<(), UniError> {
    let tx = s.tx().await?;
    tx.bulk_insert_vertices_labeled(labels, rows).await?;
    tx.commit().await?;
    Ok(())
}

fn assert_constraint(r: std::result::Result<(), UniError>, what: &str) {
    match r {
        Err(UniError::Constraint { .. }) => {}
        other => panic!("{what}: expected UniError::Constraint, got {other:?}"),
    }
}

async fn b_count(s: &Session) -> Result<i64> {
    Ok(s.query("MATCH (n:B) RETURN count(n) AS c").await?.rows()[0].get::<i64>("c")?)
}

#[tokio::test]
async fn multi_label_batch_not_null_holds_for_every_label() -> Result<()> {
    let (_db, s) = setup().await?;
    for labels in [["A", "B"], ["B", "A"]] {
        assert_constraint(
            bulk(&s, &labels, vec![props(&[("a", Value::from("x"))])]).await,
            &format!("NOT NULL of B missing, labels {labels:?}"),
        );
    }
    assert_eq!(b_count(&s).await?, 0);
    Ok(())
}

#[tokio::test]
async fn multi_label_batch_unique_holds_for_every_label() -> Result<()> {
    let (_db, s) = setup().await?;
    bulk(
        &s,
        &["B"],
        vec![props(&[("req", Value::Int(1)), ("key", Value::from("k"))])],
    )
    .await?;
    for labels in [["A", "B"], ["B", "A"]] {
        assert_constraint(
            bulk(
                &s,
                &labels,
                vec![props(&[("req", Value::Int(2)), ("key", Value::from("k"))])],
            )
            .await,
            &format!("UNIQUE of B against a committed row, labels {labels:?}"),
        );
        assert_constraint(
            bulk(
                &s,
                &labels,
                vec![
                    props(&[("req", Value::Int(3)), ("key", Value::from("dup"))]),
                    props(&[("req", Value::Int(4)), ("key", Value::from("dup"))]),
                ],
            )
            .await,
            &format!("UNIQUE of B within the batch, labels {labels:?}"),
        );
    }
    assert_eq!(b_count(&s).await?, 1);
    // A row satisfying both labels is accepted, in either order.
    bulk(
        &s,
        &["A", "B"],
        vec![props(&[("req", Value::Int(5)), ("key", Value::from("k2"))])],
    )
    .await?;
    assert_eq!(b_count(&s).await?, 2);
    Ok(())
}
