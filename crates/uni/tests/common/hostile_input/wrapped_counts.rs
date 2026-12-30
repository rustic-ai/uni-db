// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Counts around 2^32 mean themselves.
//!
//! A hop bound and the `k` of `kCore` were cut to 32 bits: `*4294967297` was
//! answered as `*1`, and `k = 4294967296` as `k = 0`. A count that cannot be
//! held is refused; one that is accepted has its own answer.
//!
//! Each test runs in a child process, so that a bound taken for the size of
//! something cannot take the machine's memory.

// Rust guideline compliant

use std::time::Duration;

use anyhow::Result;
use uni_db::Uni;

use crate::child_run::{ChildEnd, is_child, run_in_child};

const AROUND: [u64; 3] = [4_294_967_295, 4_294_967_296, 4_294_967_297];

fn in_child(test: &str) {
    let name = format!("hostile_input::wrapped_counts::{test}");
    match run_in_child(&name, Duration::from_secs(100), 16_000) {
        ChildEnd::Passed => {}
        other => panic!("{test}: {other:?}"),
    }
}

/// The chain `0 -> 1 -> 2 -> 3`.
async fn chain() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    // An algorithm takes declared labels only.
    db.schema()
        .label("N")
        .property_nullable("i", uni_db::DataType::Int64)
        .edge_type("R", &["N"], &["N"])
        .apply()
        .await?;
    db.session()
        .run("CREATE (:N {i: 0})-[:R]->(:N {i: 1})-[:R]->(:N {i: 2})-[:R]->(:N {i: 3})")
        .await?;
    Ok(db)
}

/// The number of rows of `query`; `None` when it is refused.
async fn rows(db: &Uni, query: &str) -> Option<usize> {
    db.session().query(query).await.ok().map(|r| r.len())
}

/// The chain has three walks of one hop, two of two and one of three.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hop_bound_is_not_cut() -> Result<()> {
    if !is_child() {
        in_child("a_hop_bound_is_not_cut");
        return Ok(());
    }
    let db = chain().await?;
    let walks = |bound: String| format!("MATCH (a:N)-[:R*{bound}]->(b:N) RETURN a.i, b.i");
    // Controls: ordinary bounds.
    for (bound, want) in [("1", 3), ("2..3", 3), ("..2", 5), ("1..", 6), ("4", 0)] {
        assert_eq!(
            rows(&db, &walks(bound.to_string())).await,
            Some(want),
            "*{bound}"
        );
    }
    let mut wrong = Vec::new();
    for n in AROUND {
        for (bound, want) in [
            (format!("{n}"), 0),
            (format!("{n}.."), 0),
            (format!("{n}..{}", n + 1), 0),
            (format!("..{n}"), 6),
            (format!("2..{n}"), 3),
        ] {
            match rows(&db, &walks(bound.clone())).await {
                None => {}
                Some(got) if got == want => {}
                Some(got) => wrong.push(format!("*{bound}: {got} rows, expected {want}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Every node of the chain is in its 1-core and none in a higher one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_k_of_a_core_is_not_cut() -> Result<()> {
    if !is_child() {
        in_child("the_k_of_a_core_is_not_cut");
        return Ok(());
    }
    let db = chain().await?;
    let core = |k: u64| {
        format!(
            "CALL uni.algo.kCore(['N'], ['R'], {k}) YIELD nodeId, coreNumber \
             RETURN nodeId, coreNumber"
        )
    };
    for (k, want) in [(1, 4), (2, 0)] {
        assert_eq!(rows(&db, &core(k)).await, Some(want), "k = {k}");
    }
    let mut wrong = Vec::new();
    for k in AROUND {
        if let Some(got @ 1..) = rows(&db, &core(k)).await {
            wrong.push(format!("k = {k}: {got} nodes"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
