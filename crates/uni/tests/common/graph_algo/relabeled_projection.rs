// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An algorithm over a label runs on the vertices that carry it now, not on
//! those that carried it before an unflushed relabel.

// Rust guideline compliant

use anyhow::Result;
use uni_db::Uni;

use crate::constraint_keys::{rows, write};

async fn projected(db: &Uni, label: &str) -> Result<usize> {
    let call = format!(
        "CALL uni.algo.pageRank({{nodeLabels: ['{label}'], edgeTypes: ['R']}}, {{}}) \
         YIELD nodeId RETURN nodeId"
    );
    Ok(rows(db, &call).await?.len())
}

#[tokio::test]
async fn an_unflushed_relabel_moves_a_vertex_between_projections() -> Result<()> {
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        let db = Uni::in_memory().build().await?;
        write(
            &db,
            &[
                "CREATE LABEL Old (k INT)",
                "CREATE LABEL New (k INT)",
                "CREATE EDGE TYPE R (w INT) FROM Old TO Old",
                "CREATE (:Old {k: 1}), (:Old {k: 2})",
            ],
        )
        .await?;
        if flushed {
            db.flush().await?;
        }
        write(&db, &["MATCH (n:Old {k: 1}) SET n:New REMOVE n:Old"]).await?;
        for after in ["unflushed", "flushed"] {
            if after == "flushed" {
                db.flush().await?;
            }
            let got = (projected(&db, "Old").await?, projected(&db, "New").await?);
            if got != (1, 1) {
                wrong.push(format!(
                    "vertices flushed {flushed}, relabel {after}: {got:?}, want (1, 1)"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "(Old, New):\n{}", wrong.join("\n"));
    Ok(())
}

/// A deleted vertex is not projected, before and after the flush that stores its
/// tombstone beside its older row.
#[tokio::test]
async fn a_deleted_vertex_is_not_projected() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(
        &db,
        &[
            "CREATE LABEL Old (k INT)",
            "CREATE EDGE TYPE R (w INT) FROM Old TO Old",
            "CREATE (:Old {k: 1}), (:Old {k: 2})",
        ],
    )
    .await?;
    db.flush().await?;
    write(&db, &["MATCH (n:Old {k: 1}) DELETE n"]).await?;
    let unflushed = projected(&db, "Old").await?;
    db.flush().await?;
    assert_eq!((unflushed, projected(&db, "Old").await?), (1, 1));
    Ok(())
}
