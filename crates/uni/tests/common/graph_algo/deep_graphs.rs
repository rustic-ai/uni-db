// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Algorithms over a chain far deeper than a thread's stack.

// Rust guideline compliant

use std::collections::HashMap;
use std::time::Duration;

use anyhow::Result;
use uni_db::{Uni, Value};

use crate::child_run::{ChildEnd, is_child, run_in_child};

const NATIVE: &str = "{nodeLabels: ['N'], edgeTypes: ['E']}";

/// Runs `CALL uni.algo.<name>` over a 200,000-node chain and checks that it
/// yields `want` rows.
async fn deep_chain(name: &str, output: &str, want: i64) -> Result<()> {
    const N: usize = 200_000;
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .edge_type("E", &["N"], &["N"])
        .apply()
        .await?;
    let session = db.session();
    let tx = session.tx().await?;
    let vids = tx
        .bulk_insert_vertices("N", vec![HashMap::new(); N])
        .await?;
    let edges = vids
        .windows(2)
        .map(|p| (p[0], p[1], HashMap::new()))
        .collect();
    tx.bulk_insert_edges("E", edges).await?;
    tx.commit().await?;
    let result = db
        .session()
        .query_with(&format!(
            "CALL uni.algo.{name}({NATIVE}, {{}}) YIELD {output} RETURN count(*)"
        ))
        .timeout(Duration::from_secs(120))
        .fetch_all()
        .await?;
    assert_eq!(result.rows()[0].values(), [Value::Int(want)], "{name}");
    Ok(())
}

macro_rules! deep_chain_test {
    ($test:ident, $algo:literal, $output:literal, $rows:literal) => {
        /// A long chain does not overflow the stack.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $test() -> Result<()> {
            if is_child() {
                return deep_chain($algo, $output, $rows).await;
            }
            let end = run_in_child(
                concat!("graph_algo::deep_graphs::", stringify!($test)),
                Duration::from_secs(240),
                32_768,
            );
            assert!(matches!(end, ChildEnd::Passed), "{}: {end:?}", $algo);
            Ok(())
        }
    };
}

deep_chain_test!(deep_chain_scc, "scc", "nodeId", 200_000);
deep_chain_test!(deep_chain_has_cycle, "hasCycle", "hasCycle", 1);
deep_chain_test!(deep_chain_bridges, "bridges", "source", 199_999);
deep_chain_test!(
    deep_chain_articulation_points,
    "articulationPoints",
    "node",
    199_998
);
deep_chain_test!(deep_chain_wcc, "wcc", "nodeId", 200_000);
