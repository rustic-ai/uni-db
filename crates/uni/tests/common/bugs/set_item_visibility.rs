// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Which writes a `SET` item sees, pinned to the reference openCypher behaviour.
//!
//! Each expectation below matches the reference openCypher behaviour
//! (measured; Cypher 5 and Cypher 25 agree):
//!
//! - (a) Plain `n.p = expr` items of one `SET` clause all read the entity as it
//!   was before the clause.
//! - (b) A `n += map` item is seen by the later items of the same clause.
//! - (c) A later `SET` clause sees the writes of an earlier one.
//!
//! Each test creates one node, runs one statement and reads the result back
//! with a fresh query.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(set_item_visibility)'

// Rust guideline compliant

#![allow(clippy::all)]

use anyhow::Result;
use uni_db::{Uni, Value};

/// Creates `(:N {k: 1} + props)`, runs `set` against it as
/// `MATCH (n:N {k: 1}) <set>` in a committed transaction, and returns the
/// node's `props` read back afterwards, in order.
async fn run(create_props: &str, set: &str, read: &[&str]) -> Result<Vec<Value>> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute(&format!("CREATE (:N {{k: 1{create_props}}})"))
        .await?;
    tx.commit().await?;

    let tx = db.session().tx().await?;
    tx.execute(&format!("MATCH (n:N {{k: 1}}) {set}")).await?;
    tx.commit().await?;

    let ret = read
        .iter()
        .map(|p| format!("n.{p} AS {p}"))
        .collect::<Vec<_>>()
        .join(", ");
    let rows = db
        .session()
        .query(&format!("MATCH (n:N {{k: 1}}) RETURN {ret}"))
        .await?;
    assert_eq!(rows.len(), 1, "exactly one node");
    let row = &rows.rows()[0];
    read.iter()
        .map(|p| {
            row.value(p)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("no column `{p}`"))
        })
        .collect()
}

// ── (a) plain items read the state from before the clause ───────────────────

/// Reference behaviour: `SET n.x = 100, n.y = n.x + 1` on `{x: 10}` gives `y = 11`.
#[tokio::test]
async fn set_item_visibility_a_plain_item_reads_pre_clause_value() -> Result<()> {
    let got = run(", x: 10", "SET n.x = 100, n.y = n.x + 1", &["x", "y"]).await?;
    assert_eq!(got, vec![Value::Int(100), Value::Int(11)]);
    Ok(())
}

/// Reference behaviour: `SET n.x = n.x + 1, n.x = n.x + 1` on `{x: 10}` gives `x = 11`.
#[tokio::test]
async fn set_item_visibility_a_repeated_item_reads_pre_clause_value() -> Result<()> {
    let got = run(", x: 10", "SET n.x = n.x + 1, n.x = n.x + 1", &["x"]).await?;
    assert_eq!(got, vec![Value::Int(11)]);
    Ok(())
}

/// Reference behaviour: `SET n.a = 1, n.b = n.a` on a node without `a` gives `b = NULL`.
#[tokio::test]
async fn set_item_visibility_a_new_property_unseen_by_later_item() -> Result<()> {
    let got = run("", "SET n.a = 1, n.b = n.a", &["a", "b"]).await?;
    assert_eq!(got, vec![Value::Int(1), Value::Null]);
    Ok(())
}

// ── (b) a `+=` item is seen by later items of the same clause ───────────────

/// Reference behaviour: `SET n += {x: 100}, n.y = n.x + 1` on `{x: 10}` gives `y = 101`.
#[tokio::test]
async fn set_item_visibility_b_merge_map_seen_by_later_item() -> Result<()> {
    let got = run(", x: 10", "SET n += {x: 100}, n.y = n.x + 1", &["x", "y"]).await?;
    assert_eq!(got, vec![Value::Int(100), Value::Int(101)]);
    Ok(())
}

/// Reference behaviour: `SET n += {a: 1}, n.b = n.a` on a node without `a` gives `b = 1`.
#[tokio::test]
async fn set_item_visibility_b_merge_map_new_property_seen() -> Result<()> {
    let got = run("", "SET n += {a: 1}, n.b = n.a", &["a", "b"]).await?;
    assert_eq!(got, vec![Value::Int(1), Value::Int(1)]);
    Ok(())
}

/// Reference behaviour: `SET n.a = 1, n += {b: n.a}` gives `b = 1`: a map item's right-hand
/// side sees the plain items before it.
#[tokio::test]
async fn set_item_visibility_b_merge_map_rhs_sees_earlier_plain_item() -> Result<()> {
    let got = run("", "SET n.a = 1, n += {b: n.a}", &["a", "b"]).await?;
    assert_eq!(got, vec![Value::Int(1), Value::Int(1)]);
    Ok(())
}

/// Reference behaviour: `SET n += {x: 100}, n.y = n.x + 1, n.z = n.y` on `{x: 10}` gives
/// `100, 101, NULL`: plain items after a `+=` read the post-`+=` state, but
/// still not each other.
#[tokio::test]
async fn set_item_visibility_b_plain_items_after_merge_map_unseen_by_each_other() -> Result<()> {
    let got = run(
        ", x: 10",
        "SET n += {x: 100}, n.y = n.x + 1, n.z = n.y",
        &["x", "y", "z"],
    )
    .await?;
    assert_eq!(got, vec![Value::Int(100), Value::Int(101), Value::Null]);
    Ok(())
}

/// Reference behaviour: `SET n = {x: 100}, n.y = n.x + 1` on `{x: 10}` gives `y = 101`: a
/// replacing map item is seen by later items, as `+=` is. The map keeps `k`
/// so the read-back can still find the node.
#[tokio::test]
async fn set_item_visibility_b_replace_map_seen_by_later_item() -> Result<()> {
    let got = run(
        ", x: 10",
        "SET n = {k: 1, x: 100}, n.y = n.x + 1",
        &["x", "y"],
    )
    .await?;
    assert_eq!(got, vec![Value::Int(100), Value::Int(101)]);
    Ok(())
}

/// The (b) rule on a relationship, which runs the same SET path as a node:
/// `SET r += {x: 100}, r.y = r.x + 1` on `{x: 10}` gives `y = 101`. Inferred
/// from the measured node case; not measured on a relationship.
#[tokio::test]
async fn set_item_visibility_b_relationship_merge_map_seen() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:A)-[:R {x: 10}]->(:B)").await?;
    tx.commit().await?;
    let tx = db.session().tx().await?;
    tx.execute("MATCH ()-[r:R]->() SET r += {x: 100}, r.y = r.x + 1")
        .await?;
    tx.commit().await?;
    let rows = db
        .session()
        .query("MATCH ()-[r:R]->() RETURN r.x AS x, r.y AS y")
        .await?;
    let row = &rows.rows()[0];
    assert_eq!(
        (row.value("x").cloned(), row.value("y").cloned()),
        (Some(Value::Int(100)), Some(Value::Int(101)))
    );
    Ok(())
}

// ── (c) a later SET clause sees an earlier clause's writes ──────────────────

/// Reference behaviour: `SET n.x = 100 SET n.y = n.x + 1` on `{x: 10}` gives `y = 101`.
#[tokio::test]
async fn set_item_visibility_c_later_clause_sees_earlier_clause() -> Result<()> {
    let got = run(", x: 10", "SET n.x = 100 SET n.y = n.x + 1", &["x", "y"]).await?;
    assert_eq!(got, vec![Value::Int(100), Value::Int(101)]);
    Ok(())
}
