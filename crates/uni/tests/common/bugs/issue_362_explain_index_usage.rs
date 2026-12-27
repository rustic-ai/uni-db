// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! #362: EXPLAIN index usage must survive DISTINCT, the mutation clauses and
//! UNWIND, as it does for the plain read. The collectors walked only a few
//! plan variants; they now walk every child through `LogicalPlan::children`.
//!
//! Each test asserts the correct behaviour, so it fails while the defect
//! stands, and prints the measured values beside what they should be.

use anyhow::{Result, anyhow};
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

fn ints(rows: &[uni_db::Row], col: &str) -> Result<Vec<i64>> {
    rows.iter()
        .map(|r| r.get::<i64>(col).map_err(|e| anyhow!("{col}: {e}")))
        .collect()
}

// ---------------------------------------------------------------- #362

/// #362: EXPLAIN's `index_usage` must name the HASH lookup beneath DISTINCT
/// and the mutation clauses, as it does for the plain read.
#[tokio::test(flavor = "multi_thread")]
async fn issue_362_explain_index_usage_through_wrappers() -> Result<()> {
    let db = items(4096, true).await?;
    db.flush().await?;
    let s = db.session();
    let names_hash = |e: &uni_db::ExplainOutput| {
        e.index_usage
            .iter()
            .any(|u| u.used && u.property == "name" && u.index_type == "HASH")
    };
    let cases = [
        ("plain", "MATCH (i:Item {name:'name-42'}) RETURN i.seq AS k"),
        (
            "distinct",
            "MATCH (i:Item {name:'name-42'}) RETURN DISTINCT i.seq AS k",
        ),
        (
            "set",
            "MATCH (i:Item {name:'name-42'}) SET i.seq = -1 RETURN i.seq AS k",
        ),
        ("remove", "MATCH (i:Item {name:'name-42'}) REMOVE i.seq"),
        ("delete", "MATCH (i:Item {name:'name-42'}) DETACH DELETE i"),
        (
            "with-where",
            "MATCH (i:Item {name:'name-42'}) WITH i WHERE i.seq > -5 RETURN i.seq AS k",
        ),
        (
            "unwind",
            "MATCH (i:Item {name:'name-42'}) UNWIND [1, 2] AS x RETURN i.seq + x AS k",
        ),
    ];
    let mut missing = Vec::new();
    for (tag, q) in cases {
        let explain = s.query_with(q).explain().await?;
        let named = names_hash(&explain);
        eprintln!("#362 {tag}: named={named} usage={:?}", explain.index_usage);
        if !named {
            missing.push(tag);
        }
    }
    // Runtime consultation, plain vs DISTINCT vs SET (rolled back).
    for (tag, q) in [
        ("plain", "MATCH (i:Item {name:'name-42'}) RETURN i.seq AS k"),
        (
            "distinct",
            "MATCH (i:Item {name:'name-42'}) RETURN DISTINCT i.seq AS k",
        ),
    ] {
        let (r, p) = s.query_with(q).profile().await?;
        let consulted: usize = p.runtime_stats.iter().filter_map(|o| o.index_hits).sum();
        eprintln!(
            "#362 runtime {tag}: rows={} consultations={consulted}",
            r.rows().len()
        );
    }
    let tx = s.tx().await?;
    let (_, p) = tx
        .execute_with("MATCH (i:Item {name:'name-42'}) SET i.seq = -1 RETURN i.seq AS k")
        .profile()
        .await?;
    let consulted: usize = p.runtime_stats.iter().filter_map(|o| o.index_hits).sum();
    eprintln!("#362 runtime set: consultations={consulted}");
    tx.rollback();
    let after = s
        .query("MATCH (i:Item {name:'name-42'}) RETURN i.seq AS k")
        .await?;
    assert_eq!(ints(after.rows(), "k")?, vec![42], "SET rolled back");
    assert!(
        missing.first() != Some(&"plain"),
        "control must name the index"
    );
    assert!(
        missing.is_empty(),
        "#362: EXPLAIN index_usage drops the HASH lookup under: {missing:?}"
    );
    Ok(())
}
