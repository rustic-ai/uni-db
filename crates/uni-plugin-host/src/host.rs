// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Host callback surface.
//!
//! Some plugin-host engines (meta-plugin persistence, the background-job
//! scheduler) need to run write-mode Cypher against the live database. Rather
//! than reach back into the `uni-db` `Uni` internals (which would invert the
//! crate dependency), they hold an [`HostCypherExecutor`] trait object that the
//! `uni-db` API crate implements over its `UniInner` (open `Session` → `tx()`
//! → `execute()` → `commit()`).

use uni_plugin::scheduler::CallerContext;

/// Host-provided write-mode Cypher executor.
///
/// Implemented by the `uni-db` API crate. Best-effort callers (the persistence
/// mirror) log and swallow the `Err`; the scheduler maps it to a plugin
/// `FnError` that keeps the `UniError` as its cause
/// ([`uni_plugin::FnError::with_cause`]), so a statement's typed error (an
/// `AuthorizationDenied`, a constraint violation) reaches the caller of
/// `uni.periodic.*` as the same variant. The current-thread-runtime guard / `block_in_place` handling
/// lives in the host's implementation, not here.
///
/// Every statement runs as a [`CallerContext`]: the calling session's
/// principal, session-scoped plugins and deadline for a statement run on a
/// caller's behalf (`uni.periodic.*`), [`CallerContext::system`] for the
/// database's own work.
pub trait HostCypherExecutor: Send + Sync + std::fmt::Debug {
    /// Execute a write-mode Cypher statement as `caller`, and commit it.
    ///
    /// # Errors
    ///
    /// The statement's own error, or why it could not run.
    fn execute_write_cypher(
        &self,
        caller: &CallerContext,
        cypher: &str,
    ) -> Result<(), uni_common::UniError>;

    /// Execute a write-mode Cypher statement with `params` as `caller` in its
    /// own transaction, and commit it. On an error the transaction is rolled
    /// back.
    ///
    /// # Errors
    ///
    /// The statement's own error, or why it could not run.
    fn execute_write_cypher_with_params(
        &self,
        caller: &CallerContext,
        cypher: &str,
        params: &std::collections::HashMap<String, uni_common::Value>,
    ) -> Result<(), uni_common::UniError>;

    /// Writes a record the database keeps about itself, in its own
    /// transaction, as the database itself: no policy judges it.
    ///
    /// # Errors
    ///
    /// Why the write did not commit.
    fn write_system_record(
        &self,
        record: &uni_plugin::host::SystemRecord,
    ) -> Result<(), uni_common::UniError>;

    /// Whether an authorization policy judges the statements run here.
    ///
    /// Defaults to `true`, which costs time but is always right.
    fn has_authz_policy(&self) -> bool {
        true
    }

    /// Run a read-only Cypher query with `params` as `caller` in a fresh
    /// session and return its rows. A statement that writes is refused.
    ///
    /// # Errors
    ///
    /// The query's own error, or why it could not run.
    fn query_read_cypher(
        &self,
        caller: &CallerContext,
        cypher: &str,
        params: &std::collections::HashMap<String, uni_common::Value>,
    ) -> Result<uni_plugin::scheduler::QueryRows, uni_common::UniError>;
}
