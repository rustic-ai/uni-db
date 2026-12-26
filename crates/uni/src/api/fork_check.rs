// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Checking that forks find the files they inherited.
//!
//! [`Uni::check_forks`] is the public check. The rest runs when a fork is
//! opened: correcting where it looks for inherited indexes, a warning if the
//! store is a copy, and the cause of an open that failed.

// Rust guideline compliant

use uni_common::core::fork::{ForkCheck, ForkInfo, ForkState};
use uni_common::{Result, UniError};
use uni_store::backend::table_names;
use uni_store::fork::check;
use uni_store::storage::manager::StorageManager;
use uni_store::store_utils::may_miss_a_file;

use crate::api::Uni;

impl Uni {
    /// Check that forks find the files they inherited.
    ///
    /// Checks the fork `name`, or every active fork, by name. A fork reads the
    /// files of the tables it was made from, at the path the store had then.
    /// The check compares that path with the store's and looks for each file;
    /// it opens no fork, reads no rows and changes nothing, so a read-only
    /// handle can run it. See [`ForkState`] for what it tells apart.
    ///
    /// # Errors
    ///
    /// - [`UniError::ForkNotFound`] when there is no active fork `name`.
    /// - [`UniError::ForkLifecycle`] (stage `check`) when a table cannot be
    ///   looked at. That is not taken for damage.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn example(db: uni_db::Uni) -> uni_db::Result<()> {
    /// use uni_db::ForkState;
    ///
    /// for fork in db.check_forks(None).await? {
    ///     if fork.state != ForkState::Sound {
    ///         println!("{}: {}", fork.name, fork.state);
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn check_forks(&self, name: Option<&str>) -> Result<Vec<ForkCheck>> {
        let mut forks = self.inner.fork_registry.list_active().await;
        if let Some(name) = name {
            forks.retain(|fork| fork.name == name);
            if forks.is_empty() {
                return Err(UniError::ForkNotFound {
                    name: name.to_string(),
                });
            }
        }
        forks.sort_by(|a, b| a.name.cmp(&b.name));
        let mut checks = Vec::with_capacity(forks.len());
        for fork in forks {
            let branching = self.fork_branching(&fork.name, "check")?;
            let checked = check::check_fork(branching.as_ref(), &fork).await;
            checks.push(checked.map_err(|e| UniError::ForkLifecycle {
                name: fork.name.clone(),
                stage: "check",
                source: e.into(),
            })?);
        }
        Ok(checks)
    }
}

/// Correct where a nested fork looks for the indexes it inherited.
///
/// For forks made by releases before 5.0.0; see
/// `ForkBranching::repair_inherited_indexes`. A fork that cannot be corrected
/// opens all the same: only text and vector search need an index.
pub(crate) async fn repair_inherited_indexes(fork: &ForkInfo, storage: &StorageManager) {
    let backend = storage.backend();
    if fork.parent_fork_id.is_none() || backend.check_write_fence().is_err() {
        return;
    }
    let Some(branching) = backend.branching() else {
        return;
    };
    for (table, repair) in check::repair_inherited_indexes(branching.as_ref(), fork).await {
        match repair {
            Ok(done) => {
                if !done.repaired.is_empty() {
                    tracing::info!(
                        fork = %fork.name,
                        table = %table,
                        indexes = ?done.repaired,
                        "corrected where the fork looks for inherited indexes"
                    );
                }
                if !done.missing.is_empty() {
                    tracing::warn!(
                        fork = %fork.name,
                        table = %table,
                        indexes = ?done.missing,
                        "indexes the fork inherited have no files; build them again"
                    );
                }
            }
            Err(e) => tracing::warn!(
                fork = %fork.name,
                table = %table,
                "could not check the indexes the fork inherited; text and vector search on it \
                 may fail: {e:#}"
            ),
        }
    }
}

/// Warn if this store is a copy and `fork` reads the original's files.
///
/// Nothing fails on such a fork until the original changes or goes away, so
/// opening it is the only occasion to say so.
pub(crate) async fn warn_of_a_copy(fork: &ForkInfo, storage: &StorageManager) {
    let table = table_names::main_vertex_table_name();
    let (Some(branch), Some(branching)) = (fork.datasets.get(table), storage.backend().branching())
    else {
        return;
    };
    match branching.inspect_branch(table, branch).await {
        Ok(found) if found.state == ForkState::Copied => tracing::warn!(
            fork = %fork.name,
            original = %found.base,
            "this store is a copy: the fork reads files of the original store, and breaks when \
             they are cleaned up there. Copy a store with BACKUP instead"
        ),
        Ok(_) => {}
        // Reading the fork reports what is wrong with it.
        Err(e) => tracing::warn!(
            fork = %fork.name,
            "could not check where the fork reads its files: {e:#}"
        ),
    }
}

/// `error`, or [`UniError::ForkDamaged`] if `fork` did not open over files
/// that are not where it looks for them.
pub(crate) async fn explain_failed_open(
    fork: &ForkInfo,
    storage: &StorageManager,
    error: UniError,
) -> UniError {
    let found = UniError::recover(&error);
    let over_files = match (&found, &error) {
        (Some(typed), _) => matches!(typed, UniError::ForkDamaged { .. }),
        (None, UniError::Internal(inner)) => may_miss_a_file(inner),
        (None, _) => false,
    };
    let Some(branching) = storage.backend().branching().filter(|_| over_files) else {
        return error;
    };
    // The whole fork: the read that failed knows one table only.
    match check::check_fork(branching.as_ref(), fork).await {
        Ok(check) => match check.damage() {
            Some(damage) => {
                tracing::warn!(fork = %fork.name, "the fork did not open: {error}");
                damage
            }
            None => error,
        },
        Err(e) => {
            tracing::warn!(
                fork = %fork.name,
                "the fork did not open, and its files could not be checked: {e:#}"
            );
            found.unwrap_or(error)
        }
    }
}
