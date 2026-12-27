// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a procedure changes outside the graph, tied to its transaction.
//!
//! A procedure that changes state the transaction's buffer does not hold (the
//! declared plugins) adds a [`TransactionEffect`] to the [`TransactionEffects`]
//! in scope. The transaction then carries it along: its [`SystemRecord`] is
//! written with the transaction's own rows, its durable half just before the
//! commit, and everything is undone when the transaction is.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use uni_common::Value;

use crate::FnError;

/// A node the database keeps about itself, under a label of its own.
///
/// `key` identifies it by the property `qname`. The host writes it as itself:
/// no policy judges it, no session plugin sees it, and every text is a bound
/// parameter.
#[derive(Clone, Debug, PartialEq)]
pub struct SystemRecord {
    /// The label, fixed by the code that keeps the records.
    pub label: &'static str,
    /// The record's `qname`.
    pub key: String,
    /// The properties to set, or `None` to delete the record.
    pub properties: Option<HashMap<String, Value>>,
}

/// One change outside the graph that lives and dies with a transaction.
pub trait TransactionEffect: Send + Sync + std::fmt::Debug {
    /// The graph record of this change, if it has one.
    fn record(&self) -> Option<SystemRecord>;

    /// Writes [`Self::record`] in a transaction of its own, best effort.
    ///
    /// For a change made on a fork, whose graph is not the database's, or
    /// outside a transaction.
    fn publish(&self);

    /// Makes the change durable. Called once, right before the commit point.
    ///
    /// # Errors
    ///
    /// An error refuses the commit.
    fn prepare(&self) -> Result<(), FnError>;

    /// The transaction committed: nothing will undo the change anymore.
    fn commit(&self);

    /// Undoes the change, whether or not it was prepared.
    fn rollback(&self);
}

/// The changes one transaction made outside the graph, in order.
#[derive(Debug, Default)]
pub struct TransactionEffects {
    list: Mutex<Vec<Arc<dyn TransactionEffect>>>,
}

impl TransactionEffects {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Arc<dyn TransactionEffect>>> {
        // Every update is a single push or take.
        self.list.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds a change that has been applied.
    pub fn add(&self, effect: Arc<dyn TransactionEffect>) {
        self.lock().push(effect);
    }

    /// The graph records of the changes, oldest first.
    #[must_use]
    pub fn records(&self) -> Vec<SystemRecord> {
        let effects = self.lock().clone();
        effects.iter().filter_map(|e| e.record()).collect()
    }

    /// Makes every change durable, oldest first.
    ///
    /// # Errors
    ///
    /// The first failure; the caller then rolls back.
    pub fn prepare(&self) -> Result<(), FnError> {
        let effects = self.lock().clone();
        effects.iter().try_for_each(|e| e.prepare())
    }

    /// Writes the graph records outside the transaction, oldest first.
    pub fn publish(&self) {
        let effects = self.lock().clone();
        effects.iter().for_each(|e| e.publish());
    }

    /// Hands the changes over, for work that outlives the transaction.
    ///
    /// A later [`rollback`](Self::rollback) of `self` no longer undoes them.
    #[must_use]
    pub fn take(&self) -> Self {
        Self {
            list: Mutex::new(std::mem::take(&mut *self.lock())),
        }
    }

    /// Settles every change as committed.
    pub fn commit(&self) {
        let effects = std::mem::take(&mut *self.lock());
        effects.iter().for_each(|e| e.commit());
    }

    /// Undoes every change, newest first.
    pub fn rollback(&self) {
        let effects = std::mem::take(&mut *self.lock());
        effects.iter().rev().for_each(|e| e.rollback());
    }
}

tokio::task_local! {
    /// The effects of the transaction whose statement runs now. Installed with
    /// the statement's plugin context, as the principal is.
    pub static CURRENT_EFFECTS: Arc<TransactionEffects>;
}

/// The effects of the running statement's transaction, if it has one.
#[must_use]
pub fn current_effects() -> Option<Arc<TransactionEffects>> {
    CURRENT_EFFECTS.try_with(Arc::clone).ok()
}
