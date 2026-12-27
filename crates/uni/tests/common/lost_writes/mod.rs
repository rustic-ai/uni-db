// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Writes that were reported done and then lost, or committed in part.

// Rust guideline compliant

mod bulk;
mod edge_crdt;
mod fault_resilience;
mod prepared;

use anyhow::Result;
use uni_db::{Uni, Value};

/// Rows of `cypher` on a fresh session, as value vectors.
pub(crate) async fn rows(db: &Uni, cypher: &str) -> Result<Vec<Vec<Value>>> {
    let result = db.session().query(cypher).await?;
    Ok(result.rows().iter().map(|r| r.values().to_vec()).collect())
}

/// The single value of a one-row, one-column query.
pub(crate) async fn scalar(db: &Uni, cypher: &str) -> Result<Value> {
    let rows = rows(db, cypher).await?;
    anyhow::ensure!(
        rows.len() == 1 && rows[0].len() == 1,
        "{cypher}: expected one cell, got {rows:?}"
    );
    Ok(rows[0][0].clone())
}

/// Commits each statement in one transaction.
pub(crate) async fn write(db: &Uni, statements: &[&str]) -> Result<()> {
    let session = db.session();
    let tx = session.tx().await?;
    for s in statements {
        tx.execute(s).await?;
    }
    tx.commit().await?;
    Ok(())
}
