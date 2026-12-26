// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Whether a fork finds the files it inherited from the tables it was made of.
//!
//! [`check_fork`] looks at every table. [`BranchRead::explain`] looks at one,
//! after a read of it failed, and names the cause if the files are it. A fork
//! is never refused for damage: what still reads can be saved.

// Rust guideline compliant

use std::sync::Arc;

use anyhow::{Context, Result};
use futures::{StreamExt, TryStreamExt};
use uni_common::UniError;
use uni_common::core::fork::{ForkCheck, ForkInfo, ForkTableCheck};

use crate::backend::branching::{ForkBranching, IndexBaseRepair};

/// Tables looked at together.
const TABLES_AT_ONCE: usize = 16;

/// Checks every table of `fork`.
///
/// Reads the store only, and does not open the fork.
///
/// # Errors
///
/// Returns an error if a table's branch cannot be opened, or a lookup fails
/// for another reason than a file's absence.
pub async fn check_fork(branching: &dyn ForkBranching, fork: &ForkInfo) -> Result<ForkCheck> {
    let checks: Vec<_> = fork
        .datasets
        .iter()
        .map(|(table, branch)| check_table(branching, &fork.name, table, branch))
        .collect();
    let tables = futures::stream::iter(checks)
        .buffer_unordered(TABLES_AT_ONCE)
        .try_collect()
        .await?;
    Ok(ForkCheck::new(fork.name.as_str(), tables))
}

/// [`check_fork`] for one table.
async fn check_table(
    branching: &dyn ForkBranching,
    fork: &str,
    table: &str,
    branch: &str,
) -> Result<ForkTableCheck> {
    branching
        .inspect_branch(table, branch)
        .await
        .with_context(|| format!("check table '{table}' of fork '{fork}'"))
}

/// Corrects where the tables of `fork` look for inherited indexes.
///
/// Returns the outcome for each table that had something to correct, lacks an
/// index or failed; see [`ForkBranching::repair_inherited_indexes`]. A table
/// that fails does not stop the others.
pub async fn repair_inherited_indexes(
    branching: &dyn ForkBranching,
    fork: &ForkInfo,
) -> Vec<(String, Result<IndexBaseRepair>)> {
    let repairs: Vec<_> = fork
        .datasets
        .iter()
        .map(|(table, branch)| repair_table(branching, table, branch))
        .collect();
    let mut outcomes: Vec<(String, Result<IndexBaseRepair>)> = futures::stream::iter(repairs)
        .buffer_unordered(TABLES_AT_ONCE)
        .collect()
        .await;
    let nothing = IndexBaseRepair::default();
    outcomes.retain(|(_, repair)| !matches!(repair, Ok(done) if *done == nothing));
    outcomes
}

/// [`repair_inherited_indexes`] for one table, with its name.
async fn repair_table(
    branching: &dyn ForkBranching,
    table: &str,
    branch: &str,
) -> (String, Result<IndexBaseRepair>) {
    let repair = branching.repair_inherited_indexes(table, branch).await;
    (table.to_string(), repair)
}

/// A read of a fork's branch of one table, to explain if it fails.
#[derive(Clone)]
pub(crate) struct BranchRead {
    pub(crate) branching: Option<Arc<dyn ForkBranching>>,
    pub(crate) fork: String,
    pub(crate) table: String,
    pub(crate) branch: String,
}

impl BranchRead {
    /// `error`, or [`UniError::ForkDamaged`] if the read failed over a file
    /// that is not where the fork looks for it.
    pub(crate) async fn explain(&self, error: anyhow::Error) -> anyhow::Error {
        let Some(branching) = self.branching.as_deref() else {
            return error;
        };
        if UniError::recover_anyhow(&error).is_some()
            || !crate::store_utils::may_miss_a_file(&error)
        {
            return error;
        }
        let check = match branching.inspect_branch(&self.table, &self.branch).await {
            Ok(table) => ForkCheck::new(self.fork.as_str(), vec![table]),
            Err(e) => {
                // The read's own error says more than that of the check.
                tracing::warn!(
                    fork = %self.fork,
                    table = %self.table,
                    "a read of the fork failed, and its files could not be checked: {e:#}"
                );
                return error;
            }
        };
        match check.damage() {
            Some(damage) => {
                tracing::warn!(
                    fork = %self.fork,
                    table = %self.table,
                    example = check.tables[0].example.as_deref().unwrap_or_default(),
                    base = %check.tables[0].base,
                    "a read of the fork failed because files are missing: {error:#}"
                );
                anyhow::Error::new(damage)
            }
            None => error,
        }
    }
}
