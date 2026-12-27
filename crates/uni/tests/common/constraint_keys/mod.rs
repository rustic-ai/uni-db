// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Constraints give one verdict, whichever path writes a row and wherever the
//! rows it is compared with are.

// Rust guideline compliant

mod compacted_edges;
mod concurrent_delete;
mod concurrent_load;
mod differential;
mod equality;
mod relabel;
mod removal;
mod statement_end;
mod write_paths;

use anyhow::Result;
use uni_common::core::schema::{Constraint, ConstraintTarget, ConstraintType};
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

/// The verdict on a write: accepted, or refused by a constraint. Any other
/// failure (a timeout, a broken read) is no verdict.
fn verdict<T, E: std::fmt::Display>(outcome: std::result::Result<T, E>) -> Result<bool> {
    match outcome {
        Ok(_) => Ok(true),
        Err(e) => {
            let text = format!("{e:#}");
            anyhow::ensure!(
                text.to_lowercase().contains("constraint"),
                "not a verdict: {text}"
            );
            Ok(false)
        }
    }
}

/// A UNIQUE constraint on property `v` of `target`.
fn unique(name: &str, target: ConstraintTarget) -> Constraint {
    Constraint {
        name: name.to_string(),
        constraint_type: ConstraintType::Unique {
            properties: vec!["v".to_string()],
        },
        target,
        enabled: true,
    }
}
