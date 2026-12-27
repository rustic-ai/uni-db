// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Repro for #365: PROFILE planned with a planner that lacked the cardinality
//! cache, so its embedded EXPLAIN reported the 100-row constant.
//!
//! The test asserts the correct behaviour and prints the measured values.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, IndexType, ScalarType, Uni, UniConfig};

fn quiet_config() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: usize::MAX,
        ..Default::default()
    }
}

/// `n` items with `seq` = a permutation of `0..n` and `name` = `name-{seq}`.
async fn items(n: i64, hash_index: bool) -> Result<Uni> {
    let db = Uni::in_memory().config(quiet_config()).build().await?;
    let mut label = db
        .schema()
        .label("Item")
        .property("seq", DataType::Int64)
        .property("name", DataType::String);
    if hash_index {
        label = label.index("name", IndexType::Scalar(ScalarType::Hash));
    }
    label
        .done()
        .label("Tag")
        .property("t", DataType::Int64)
        .done()
        .edge_type("MEMBER", &["Item"], &["Tag"])
        .property("pos", DataType::Int64)
        .done()
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    // A fixed permutation (multiplier coprime with any power of two).
    tx.execute(&format!(
        "UNWIND range(0, {last}) AS x \
         WITH (x * 2654435761) % {n} AS s \
         CREATE (:Item {{seq: s, name: 'name-' + toString(s)}})",
        last = n - 1
    ))
    .await?;
    tx.commit().await?;
    Ok(db)
}

// ---------------------------------------------------------------- #365

/// #365: PROFILE's embedded explanation must use the cardinality cache the
/// standalone EXPLAIN uses.
#[tokio::test(flavor = "multi_thread")]
async fn issue_365_profile_explain_uses_cached_cardinality() -> Result<()> {
    let db = items(32, false).await?;
    db.flush().await?;
    let cached = db
        .storage()
        .refresh_row_count(&uni_store::storage::cardinality::CardinalityKey::Vertex(
            "Item".into(),
        ))
        .await?;
    let s = db.session();
    let q = "MATCH (i:Item) RETURN i.seq AS k";
    let standalone = s.query_with(q).explain().await?;
    let (r, p) = s.query_with(q).profile().await?;
    let distinct = s
        .query_with("MATCH (i:Item) RETURN DISTINCT i.seq AS k")
        .explain()
        .await?;
    eprintln!(
        "#365 cached={cached:?} standalone={} embedded={} (cost {}) rows={} | standalone DISTINCT={}",
        standalone.cost_estimates.estimated_rows,
        p.explain.cost_estimates.estimated_rows,
        p.explain.cost_estimates.estimated_cost,
        r.rows().len(),
        distinct.cost_estimates.estimated_rows,
    );
    assert_eq!(cached, Some(32));
    assert_eq!(r.rows().len(), 32);
    assert_eq!(standalone.cost_estimates.estimated_rows, 32.0);
    assert_eq!(
        p.explain.cost_estimates.estimated_rows, 32.0,
        "#365: PROFILE's embedded EXPLAIN fell back to the 100-row constant"
    );
    Ok(())
}

// ------------------------------------------------- class audit (#360-#364)
