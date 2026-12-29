// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Typed Python exception hierarchy mirroring [`uni_common::UniError`] variants.
//!
//! Every `UniError` variant maps to a dedicated Python exception class rooted
//! under `UniError(Exception)`.  This lets Python callers write
//! `except uni_db.UniLabelNotFoundError` instead of matching on message strings.
//!
//! [`uni_error_to_pyerr`] names every variant: it carries
//! `#[deny(clippy::wildcard_enum_match_arm)]` (enforced by the
//! `exhaustive-match` rule in `scripts/ci/check_source_patterns.py`), so a new
//! `UniError` variant fails clippy until it is mapped here.

use pyo3::prelude::*;
use pyo3::{create_exception, exceptions::PyException};

// ============================================================================
// Exception hierarchy
// ============================================================================

// Base
create_exception!(
    _uni_db,
    UniError,
    PyException,
    "Base exception for all Uni database errors."
);

// Database lifecycle
create_exception!(
    _uni_db,
    UniNotFoundError,
    UniError,
    "Database path does not exist."
);
create_exception!(
    _uni_db,
    UniDatabaseLockedError,
    UniError,
    "Database is locked by another process."
);

// Schema errors
create_exception!(
    _uni_db,
    UniSchemaError,
    UniError,
    "Schema definition or migration error."
);
create_exception!(
    _uni_db,
    UniLabelNotFoundError,
    UniError,
    "Label not found in schema."
);
create_exception!(
    _uni_db,
    UniEdgeTypeNotFoundError,
    UniError,
    "Edge type not found in schema."
);
create_exception!(
    _uni_db,
    UniPropertyNotFoundError,
    UniError,
    "Property not found on entity."
);
create_exception!(_uni_db, UniIndexNotFoundError, UniError, "Index not found.");
create_exception!(
    _uni_db,
    UniLabelAlreadyExistsError,
    UniError,
    "Label already exists in schema."
);
create_exception!(
    _uni_db,
    UniEdgeTypeAlreadyExistsError,
    UniError,
    "Edge type already exists in schema."
);
create_exception!(
    _uni_db,
    UniConstraintError,
    UniError,
    "Constraint violation."
);
create_exception!(
    _uni_db,
    UniEdgeEndpointError,
    UniConstraintError,
    "A relationship's endpoint does not carry a label its declared edge type \
     allows. Carries `edge_type`, `endpoint` ('source' or 'target'), `labels` \
     and `allowed`."
);
create_exception!(
    _uni_db,
    UniEdgeIdentityError,
    UniConstraintError,
    "A property write (SET / REMOVE) on a relationship named endpoints or a \
     type other than the stored ones. Carries `eid`, `stored` and `requested` \
     (each `(src)-[:TYPE]->(dst)`)."
);
create_exception!(
    _uni_db,
    UniInvalidIdentifierError,
    UniError,
    "Invalid identifier name."
);

// Query & parse errors
create_exception!(
    _uni_db,
    UniParseError,
    UniError,
    "Cypher or Locy parse error."
);
create_exception!(_uni_db, UniQueryError, UniError, "Query execution error.");
create_exception!(
    _uni_db,
    UniEphemeralWriteError,
    UniQueryError,
    "A write targeted an ephemeral (in-query, return-only) node or edge, such \
     as one `uni.create.vNode` minted. Carries `kind` (`node` or `edge`) and `id`."
);
create_exception!(
    _uni_db,
    UniTriggerRejectedError,
    UniError,
    "A synchronous before-mutation or before-commit trigger rejected the \
     commit. Carries `trigger` and `reason`."
);
create_exception!(
    _uni_db,
    UniModelCalibrationNotRegisteredError,
    UniQueryError,
    "A Locy model declares `CALIBRATION <method>` but the classifier registered \
     under its name carries no calibrator of that method. Carries `model`, \
     `declared` and `registered`."
);
create_exception!(
    _uni_db,
    UniParameterMissingError,
    UniQueryError,
    "A query refers to a `$parameter` the call did not supply. Carries \
     `names`, the missing parameters without the `$`."
);
create_exception!(_uni_db, UniTypeError, UniError, "Type mismatch error.");

// Transaction errors
create_exception!(_uni_db, UniTransactionError, UniError, "Transaction error.");
create_exception!(
    _uni_db,
    UniUncommittedWritesError,
    UniTransactionError,
    "The operation cannot run in a transaction that holds uncommitted writes, \
     because its effect is not transactional. Carries `operation` and `reason`."
);
create_exception!(
    _uni_db,
    UniTransactionRollbackOnlyError,
    UniTransactionError,
    "A previous statement in this transaction failed, so it can only be rolled \
     back: every further statement and `commit()` is refused. Roll back and \
     retry in a fresh transaction."
);
create_exception!(
    _uni_db,
    UniTransactionConflictError,
    UniError,
    "Transaction serialization conflict."
);
create_exception!(
    _uni_db,
    UniTransactionAlreadyCompletedError,
    UniError,
    "Transaction has already been committed or rolled back."
);
create_exception!(
    _uni_db,
    UniTransactionExpiredError,
    UniError,
    "Transaction exceeded its deadline."
);
create_exception!(
    _uni_db,
    UniCommitTimeoutError,
    UniError,
    "Transaction commit timed out waiting for the writer lock."
);
create_exception!(
    _uni_db,
    UniConstraintConflictError,
    UniError,
    "Commit-time uniqueness race (e.g. concurrent MERGE on the same key). \
     Retriable — unlike UniConstraintError, which is a non-retriable \
     constraint violation."
);
create_exception!(
    _uni_db,
    UniLockTimeoutError,
    UniError,
    "Timed out waiting for a FOR UPDATE row lock. Retriable."
);

// Resource limits
create_exception!(
    _uni_db,
    UniMemoryLimitExceededError,
    UniError,
    "Query exceeded its memory limit."
);
create_exception!(_uni_db, UniTimeoutError, UniError, "Operation timed out.");
create_exception!(
    _uni_db,
    UniWriteStalledError,
    UniError,
    "Writes are stopped: the uncompacted flush generations reached the write \
     throttle's hard limit and background compaction is disabled. Run \
     `CALL uni.admin.compact()` to resume. Carries `l1_runs` and `hard_limit`."
);
create_exception!(
    _uni_db,
    UniRegexBacktrackLimitError,
    UniError,
    "A `=~` match needed more backtracking steps than `regex_backtrack_limit` \
     allows. Carries `pattern` and `limit`."
);
create_exception!(
    _uni_db,
    UniGraphComputeIncompleteError,
    UniError,
    "A graph algorithm stopped before completing: its wall-clock deadline, its \
     iteration cap or its native-work budget ran out. Carries `reason` \
     (`timeout`, `iteration_limit` or `exhausted`), `algorithm`, `elapsed_ms`, \
     `iterations`, `work_charged` and `work_budget`."
);
create_exception!(
    _uni_db,
    UniLocyIncompleteError,
    UniError,
    "Locy evaluation stopped before completing (timeout or iteration limit). \
     Carries `reason`, strata counts, and the `skipped_rules` / \
     `complement_rules_affected` attributes; re-run with `allow_partial=True` \
     to recover the partial result instead."
);

// Access control
create_exception!(
    _uni_db,
    UniReadOnlyError,
    UniError,
    "Operation not supported on read-only database."
);
create_exception!(
    _uni_db,
    UniStoreLockedError,
    UniError,
    "The store is open for writing by another handle (attributes: store, holder)."
);
create_exception!(
    _uni_db,
    UniStaleWalError,
    UniError,
    "The WAL belongs to an earlier writer of the store (attributes: store, wal, segments)."
);
create_exception!(
    _uni_db,
    UniWriterFencedError,
    UniError,
    "This handle can no longer write: its writer lease was lost or it was closed (attribute: reason)."
);
create_exception!(
    _uni_db,
    UniPermissionDeniedError,
    UniError,
    "Permission denied."
);
create_exception!(
    _uni_db,
    UniAuthorizationDeniedError,
    UniPermissionDeniedError,
    "An authorization policy denied the operation for the session's principal \
     (attribute: reason)."
);
create_exception!(
    _uni_db,
    UniAuthenticationError,
    UniError,
    "The credentials matched no authentication provider, or the provider \
     rejected them (attribute: reason)."
);

// Storage & I/O
create_exception!(_uni_db, UniStorageError, UniError, "Storage layer error.");
create_exception!(_uni_db, UniIOError, UniError, "I/O error.");
create_exception!(_uni_db, UniInternalError, UniError, "Internal error.");

// Snapshot
create_exception!(
    _uni_db,
    UniSnapshotNotFoundError,
    UniError,
    "Snapshot not found."
);

// Arguments
create_exception!(
    _uni_db,
    UniInvalidArgumentError,
    UniError,
    "Invalid argument."
);

// Concurrency
create_exception!(
    _uni_db,
    UniWriteContextAlreadyActiveError,
    UniError,
    "A write context is already active on the session."
);
create_exception!(
    _uni_db,
    UniCancelledError,
    UniError,
    "Operation was cancelled."
);

// Locy-specific
create_exception!(
    _uni_db,
    UniStaleDerivedFactsError,
    UniError,
    "Derived facts are stale relative to the current database version."
);
create_exception!(
    _uni_db,
    UniRuleConflictError,
    UniError,
    "Locy rule conflict during promotion."
);
create_exception!(
    _uni_db,
    UniHookRejectedError,
    UniError,
    "A session hook rejected the operation."
);
create_exception!(
    _uni_db,
    UniLocyCompileError,
    UniQueryError,
    "Locy program compilation error."
);
// Fork lifecycle (Phase 4b)
create_exception!(
    _uni_db,
    UniForkNotFoundError,
    UniError,
    "Fork with the given name does not exist."
);
create_exception!(
    _uni_db,
    UniForkNameInvalidError,
    UniInvalidArgumentError,
    "The fork name is empty, all whitespace, too long, or contains control \
     characters; nothing was created (attribute: reason)."
);
create_exception!(
    _uni_db,
    UniForkAlreadyExistsError,
    UniError,
    "Session::fork(name).new_() called against an existing fork."
);
create_exception!(
    _uni_db,
    UniForkInUseError,
    UniError,
    "Drop refused because forked sessions are still alive on the fork. \
     Carries `holder_count: int` attribute."
);
create_exception!(
    _uni_db,
    UniForkInflightTxError,
    UniError,
    "Drop refused because a transaction has uncommitted mutations on the fork."
);
create_exception!(
    _uni_db,
    UniRestoreBlockedByForksError,
    UniError,
    "restore_snapshot refused because the database has forks: a restore does \
     not rewind fork branches. Drop them first. Carries `forks: list[str]`."
);
create_exception!(
    _uni_db,
    UniRestoreBlockedError,
    UniError,
    "restore_snapshot refused because of what runs beside it: an open \
     transaction, a publishing bulk load or a failed flush. Nothing was \
     restored. Carries `reason: str`."
);
create_exception!(
    _uni_db,
    UniStoreRestoredError,
    UniError,
    "A snapshot was restored, or a property renamed or dropped, since this \
     statement, transaction or bulk load began. Nothing of it was applied. \
     Retriable."
);
create_exception!(
    _uni_db,
    UniPropertyChangeBlockedError,
    UniError,
    "ALTER ... RENAME PROPERTY or DROP PROPERTY refused because of what uses \
     the property or the new name. Nothing was changed. Carries \
     `entity: str`, `property: str`, `change: str` (\"rename\" or \"drop\") \
     and `blockers: list[str]`."
);
create_exception!(
    _uni_db,
    UniForkHasChildrenError,
    UniError,
    "drop_fork refused because nested children exist. Use drop_fork_cascade. \
     Carries `children: list[str]` attribute."
);
create_exception!(
    _uni_db,
    UniForkTaggedError,
    UniError,
    "drop_fork / drop_fork_cascade refused because a fork has tags; nothing \
     was dropped. Untag it first. Carries `name: str` and `tags: list[str]`."
);
create_exception!(
    _uni_db,
    UniForkDamagedError,
    UniError,
    "Opening or reading a fork failed because files it needs are not where it \
     looks for them. The primary graph and the fork's other tables still read. \
     Carries `name: str`, `state: str` (`damaged`, `moved` or `copied`), \
     `tables: list[str]` and `missing: int`, the files with rows that are missing."
);
create_exception!(
    _uni_db,
    UniForkSubtreeInUseError,
    UniError,
    "drop_fork_cascade refused because the subtree has live sessions / open txes. \
     Carries `blockers: list[str]` attribute."
);
create_exception!(
    _uni_db,
    UniForkBudgetExceededError,
    UniError,
    "Fork budget cap reached. Carries `current: int` and `max: int` attributes."
);
create_exception!(
    _uni_db,
    UniForkCorruptRegistryError,
    UniError,
    "Fork registry on disk is malformed."
);
create_exception!(
    _uni_db,
    UniForkLifecycleError,
    UniError,
    "A 2PC step on a fork lifecycle operation failed. Carries `stage: str` attribute."
);

create_exception!(
    _uni_db,
    UniLocyRuntimeError,
    UniQueryError,
    "Locy program runtime error."
);

create_exception!(
    _uni_db,
    UniBulkCommitIncompleteError,
    UniError,
    "A bulk load is COMMITTED but its publish could not be finished by the commit. It stays \
     hidden while a background task completes it, or the next open does, exactly once. Do NOT \
     retry the load. Carries `load_id: str` and `reason: str` attributes."
);

create_exception!(
    _uni_db,
    UniBulkCommitOutcomeUnknownError,
    UniError,
    "Whether a bulk load committed is unknown: writing its commit marker failed and reading \
     it back did not decide. Reopen the database, then call `bulk_load_applied(load_id)` \
     before retrying. Carries `load_id: str` and `reason: str` attributes."
);

create_exception!(
    _uni_db,
    UniBulkLoadFailedError,
    UniError,
    "An insert, append or flush of a bulk load failed after it had taken rows, so the load \
     cannot be committed. Nothing of it was stored; start a new load. Carries \
     `load_id: str` and `reason: str` (the first failure) attributes."
);

create_exception!(
    _uni_db,
    UniBulkLoadBlockedByTriggerError,
    UniError,
    "A bulk load was refused because a synchronous before-trigger watches what it writes: \
     a load's events are emitted only once it is visible, too late for the trigger to veto \
     it. Nothing of the load was written. Load with `skip_before_triggers(True)` to load \
     anyway without running those triggers. Carries `trigger: str` and `target: str` \
     (`label 'A'` / `edge type 'R'`)."
);

create_exception!(
    _uni_db,
    UniBulkLoadUnsupportedError,
    UniError,
    "The storage backend cannot run a bulk load (it cannot stage rows). Use transactional \
     writes instead. Carries `reason: str`."
);

create_exception!(
    _uni_db,
    UniForkWritesNotYetSupportedError,
    UniError,
    "A write through a fork was refused because the fork cannot take writes."
);

create_exception!(
    _uni_db,
    UniPluginError,
    UniError,
    "A plugin install, reload or removal was refused. Carries `plugin: str` and `reason: str` \
     (`already_installed`, `not_installed`, `abi_unsupported`, `scope_unsupported`, \
     `dependency_missing`, `in_use`, `init_failed`, `surface_unsupported`, \
     `manifest_mismatch`, `guest_reload`, `trigger_predicate`, `limit_above_host`)."
);
create_exception!(
    _uni_db,
    UniPluginInitError,
    UniPluginError,
    "A plugin's init() failed; nothing of it was installed (reason `init_failed`)."
);
create_exception!(
    _uni_db,
    UniPluginInUseError,
    UniPluginError,
    "Another installed plugin depends on this one (reason `in_use`); remove the dependents first."
);
create_exception!(
    _uni_db,
    UniPluginDependencyError,
    UniPluginError,
    "A non-optional `depends_on` entry is not installed at a satisfying version (reason \
     `dependency_missing`)."
);
create_exception!(
    _uni_db,
    UniPluginAbiError,
    UniPluginError,
    "The plugin manifest's `abi` range matches no ABI the host supports (reason \
     `abi_unsupported`)."
);
create_exception!(
    _uni_db,
    UniPluginLimitError,
    UniError,
    "A call into a guest plugin went over a limit and was stopped. Carries `plugin: str` and \
     `limit: str`, the `plugin_limits` key that sets it (`call_timeout`, `fuel_per_call`, \
     `max_memory_bytes`, `max_output_bytes`, `max_call_depth`, `max_concurrent_calls`)."
);

// ============================================================================
// Error conversion
// ============================================================================

/// Convert a [`uni_common::UniError`] into the matching typed Python exception.
/// Reports a shutdown failure as a `RuntimeWarning`, for a context-manager
/// exit that is already propagating an exception: raising would replace it.
pub fn warn_shutdown_failed(py: Python<'_>, e: &PyErr) {
    let message = format!("shutdown on context exit failed: {e}");
    let message = std::ffi::CString::new(message.replace('\0', " "))
        .unwrap_or_else(|_| c"shutdown on context exit failed".to_owned());
    let category = py.get_type::<pyo3::exceptions::PyRuntimeWarning>();
    // A warning filter set to "error" turns this into an exception; it is
    // reported rather than replacing the one already propagating.
    if let Err(warn_err) = PyErr::warn(py, &category, &message, 1) {
        warn_err.write_unraisable(py, None);
    }
}

///
/// Every variant is named: a new one fails clippy here until it is mapped.
#[deny(clippy::wildcard_enum_match_arm)]
pub fn uni_error_to_pyerr(e: uni_common::UniError) -> PyErr {
    use uni_common::UniError::*;
    let msg = e.to_string();
    match e {
        NotFound { .. } => UniNotFoundError::new_err(msg),
        Schema { .. } => UniSchemaError::new_err(msg),
        Parse { .. } => UniParseError::new_err(msg),
        // Wherever a program is compiled: a run, a rule's registration, an open.
        Query { .. } if uni_db::locy::is_compile_error(&e) => UniLocyCompileError::new_err(msg),
        Query { .. } => UniQueryError::new_err(msg),
        Transaction { .. } => UniTransactionError::new_err(msg),
        TransactionConflict { .. } => UniTransactionConflictError::new_err(msg),
        // SSI/OCC conflicts: previously fell through to the generic
        // `UniError` catch-all, making retriable contention impossible to
        // catch distinctly from Python.
        SerializationConflict { .. } => UniTransactionConflictError::new_err(msg),
        ConstraintConflict { .. } => UniConstraintConflictError::new_err(msg),
        LockTimeout { .. } => UniLockTimeoutError::new_err(msg),
        StoreRestored => UniStoreRestoredError::new_err(msg),
        TransactionAlreadyCompleted => UniTransactionAlreadyCompletedError::new_err(msg),
        TransactionRollbackOnly => UniTransactionRollbackOnlyError::new_err(msg),
        ReadOnly { .. } => UniReadOnlyError::new_err(msg),
        StoreLocked { store, holder } => {
            let err = UniStoreLockedError::new_err(msg);
            Python::attach(|py| -> PyResult<()> {
                let val = err.value(py);
                val.setattr("store", store.as_str())?;
                val.setattr("holder", holder.as_str())?;
                Ok(())
            })
            .ok();
            err
        }
        StaleWal {
            store,
            wal,
            segments,
        } => {
            let err = UniStaleWalError::new_err(msg);
            Python::attach(|py| -> PyResult<()> {
                let val = err.value(py);
                val.setattr("store", store.as_str())?;
                val.setattr("wal", wal.as_str())?;
                val.setattr("segments", segments)?;
                Ok(())
            })
            .ok();
            err
        }
        WriterFenced { reason } => {
            let err = UniWriterFencedError::new_err(msg);
            Python::attach(|py| err.value(py).setattr("reason", reason.as_str())).ok();
            err
        }
        LabelNotFound { .. } => UniLabelNotFoundError::new_err(msg),
        EdgeTypeNotFound { .. } => UniEdgeTypeNotFoundError::new_err(msg),
        PropertyNotFound { .. } => UniPropertyNotFoundError::new_err(msg),
        IndexNotFound { .. } => UniIndexNotFoundError::new_err(msg),
        SnapshotNotFound { snapshot_id } => {
            fork_err_with(UniSnapshotNotFoundError::new_err(msg), |_py, val| {
                val.setattr("snapshot_id", snapshot_id.as_str())?;
                Ok(())
            })
        }
        MemoryLimitExceeded { .. } => UniMemoryLimitExceededError::new_err(msg),
        RegexBacktrackLimit { pattern, limit } => {
            fork_err_with(UniRegexBacktrackLimitError::new_err(msg), |_py, val| {
                val.setattr("pattern", pattern)?;
                val.setattr("limit", limit)?;
                Ok(())
            })
        }
        DatabaseLocked => UniDatabaseLockedError::new_err(msg),
        Timeout { .. } => UniTimeoutError::new_err(msg),
        // A fork drop whose pending flushes did not drain within
        // `drop_fork_drain_timeout`: a timeout, retriable once they finish.
        PendingFlushTimeout { .. } => UniTimeoutError::new_err(msg),
        LocyIncomplete { detail } => {
            fork_err_with(UniLocyIncompleteError::new_err(msg), |py, val| {
                val.setattr("reason", detail.reason.as_str())?;
                val.setattr("elapsed_ms", detail.elapsed_ms)?;
                val.setattr("limit_ms", detail.limit_ms)?;
                val.setattr("max_iterations", detail.max_iterations)?;
                val.setattr("completed_strata", detail.completed_strata)?;
                val.setattr("total_strata", detail.total_strata)?;
                val.setattr(
                    "incomplete_rules",
                    pyo3::types::PyList::new(py, &detail.incomplete_rules)?,
                )?;
                val.setattr(
                    "skipped_rules",
                    pyo3::types::PyList::new(py, &detail.skipped_rules)?,
                )?;
                val.setattr(
                    "complement_rules_affected",
                    pyo3::types::PyList::new(py, &detail.complement_rules_affected)?,
                )?;
                Ok(())
            })
        }
        GraphComputeIncomplete { detail } => {
            fork_err_with(UniGraphComputeIncompleteError::new_err(msg), |_py, val| {
                val.setattr("reason", detail.reason.as_str())?;
                val.setattr("algorithm", detail.algorithm.as_str())?;
                val.setattr("elapsed_ms", detail.elapsed_ms)?;
                val.setattr("iterations", detail.iterations)?;
                val.setattr("work_charged", detail.work_charged)?;
                val.setattr("work_budget", detail.work_budget)?;
                Ok(())
            })
        }
        Type { .. } => UniTypeError::new_err(msg),
        Constraint { .. } => UniConstraintError::new_err(msg),
        Storage { .. } => UniStorageError::new_err(msg),
        Io(_) => UniIOError::new_err(msg),
        Internal(_) => UniInternalError::new_err(msg),
        InvalidIdentifier { .. } => UniInvalidIdentifierError::new_err(msg),
        LabelAlreadyExists { .. } => UniLabelAlreadyExistsError::new_err(msg),
        EdgeTypeAlreadyExists { .. } => UniEdgeTypeAlreadyExistsError::new_err(msg),
        PermissionDenied { .. } => UniPermissionDeniedError::new_err(msg),
        InvalidArgument { .. } => UniInvalidArgumentError::new_err(msg),
        WriteContextAlreadyActive { .. } => UniWriteContextAlreadyActiveError::new_err(msg),
        CommitTimeout { .. } => UniCommitTimeoutError::new_err(msg),
        TransactionExpired { .. } => UniTransactionExpiredError::new_err(msg),
        Cancelled => UniCancelledError::new_err(msg),
        StaleDerivedFacts { .. } => UniStaleDerivedFactsError::new_err(msg),
        RuleConflict { .. } => UniRuleConflictError::new_err(msg),
        HookRejected { .. } => UniHookRejectedError::new_err(msg),
        TriggerRejected { trigger, reason } => {
            fork_err_with(UniTriggerRejectedError::new_err(msg), |_py, val| {
                val.setattr("trigger", trigger)?;
                val.setattr("reason", reason)?;
                Ok(())
            })
        }
        AuthenticationFailed { reason } => {
            fork_err_with_attrs::<UniAuthenticationError>(msg, &[("reason", reason)])
        }
        AuthorizationDenied { reason } => {
            fork_err_with_attrs::<UniAuthorizationDeniedError>(msg, &[("reason", reason)])
        }
        EphemeralWriteAttempt { kind, id } => {
            fork_err_with(UniEphemeralWriteError::new_err(msg), |_py, val| {
                val.setattr("kind", kind)?;
                val.setattr("id", id)?;
                Ok(())
            })
        }
        ForkNameInvalid { reason } => {
            fork_err_with_attrs::<UniForkNameInvalidError>(msg, &[("reason", reason)])
        }

        // Fork lifecycle (Phase 4b). The four payload-bearing variants
        // get their fields attached as Python attributes so callers can
        // write `e.holder_count`, `e.children`, etc.
        ForkNotFound { name } => {
            fork_err_with_attrs::<UniForkNotFoundError>(msg, &[("name", name)])
        }
        ForkAlreadyExists { name } => {
            fork_err_with_attrs::<UniForkAlreadyExistsError>(msg, &[("name", name)])
        }
        ForkInUse { name, holder_count } => {
            fork_err_with(UniForkInUseError::new_err(msg), |_py, val| {
                val.setattr("name", name)?;
                val.setattr("holder_count", holder_count)?;
                Ok(())
            })
        }
        ForkInflightTx { name } => {
            fork_err_with_attrs::<UniForkInflightTxError>(msg, &[("name", name)])
        }
        ForkHasChildren { name, children } => {
            fork_err_with(UniForkHasChildrenError::new_err(msg), |py, val| {
                val.setattr("name", name)?;
                val.setattr("children", pyo3::types::PyList::new(py, &children)?)?;
                Ok(())
            })
        }
        RestoreBlockedByForks { forks } => {
            fork_err_with(UniRestoreBlockedByForksError::new_err(msg), |py, val| {
                val.setattr("forks", pyo3::types::PyList::new(py, &forks)?)?;
                Ok(())
            })
        }
        RestoreBlocked { reason } => {
            fork_err_with(UniRestoreBlockedError::new_err(msg), |_py, val| {
                val.setattr("reason", reason)?;
                Ok(())
            })
        }
        PropertyChangeBlocked {
            entity,
            property,
            change,
            blockers,
        } => fork_err_with(UniPropertyChangeBlockedError::new_err(msg), |py, val| {
            val.setattr("entity", entity)?;
            val.setattr("property", property)?;
            val.setattr("change", change)?;
            val.setattr("blockers", pyo3::types::PyList::new(py, &blockers)?)?;
            Ok(())
        }),
        ForkTagged { name, tags } => fork_err_with(UniForkTaggedError::new_err(msg), |py, val| {
            val.setattr("name", name)?;
            val.setattr("tags", pyo3::types::PyList::new(py, &tags)?)?;
            Ok(())
        }),
        ForkDamaged {
            name,
            state,
            tables,
            missing,
        } => fork_err_with(UniForkDamagedError::new_err(msg), |py, val| {
            val.setattr("name", name)?;
            val.setattr("state", state.as_str())?;
            val.setattr("tables", pyo3::types::PyList::new(py, &tables)?)?;
            val.setattr("missing", missing)?;
            Ok(())
        }),
        ForkSubtreeInUse { blockers } => {
            fork_err_with(UniForkSubtreeInUseError::new_err(msg), |py, val| {
                val.setattr("blockers", pyo3::types::PyList::new(py, &blockers)?)?;
                Ok(())
            })
        }
        ForkBudgetExceeded { current, max } => {
            fork_err_with(UniForkBudgetExceededError::new_err(msg), |_py, val| {
                val.setattr("current", current)?;
                val.setattr("max", max)?;
                Ok(())
            })
        }
        ForkCorruptRegistry { .. } => UniForkCorruptRegistryError::new_err(msg),
        ForkLifecycle { name, stage, .. } => {
            fork_err_with(UniForkLifecycleError::new_err(msg), |_py, val| {
                val.setattr("name", name)?;
                val.setattr("stage", stage)?;
                Ok(())
            })
        }
        // No arm here maps to the base `UniError`: `check_rust_python_parity.py`
        // refuses one. Each of these three has no Python entry point today
        // (the fork-write gate is gone, every backend a Python database opens
        // stages, and only a Rust trigger plugin can be a synchronous
        // before-trigger), and each still gets its own class.
        ForkWritesNotYetSupported => UniForkWritesNotYetSupportedError::new_err(msg),
        BulkLoadUnsupported { reason } => {
            fork_err_with(UniBulkLoadUnsupportedError::new_err(msg), |_py, val| {
                val.setattr("reason", reason)?;
                Ok(())
            })
        }
        BulkLoadFailed { load_id, reason } => {
            fork_err_with(UniBulkLoadFailedError::new_err(msg), |_py, val| {
                val.setattr("load_id", load_id)?;
                val.setattr("reason", reason)?;
                Ok(())
            })
        }
        BulkLoadBlockedByTrigger { trigger, target } => fork_err_with(
            UniBulkLoadBlockedByTriggerError::new_err(msg),
            |_py, val| {
                val.setattr("trigger", trigger)?;
                val.setattr("target", target)?;
                Ok(())
            },
        ),
        BulkCommitIncomplete { load_id, message } => {
            fork_err_with(UniBulkCommitIncompleteError::new_err(msg), |_py, val| {
                val.setattr("load_id", load_id)?;
                val.setattr("reason", message)?;
                Ok(())
            })
        }
        BulkCommitOutcomeUnknown { load_id, message } => fork_err_with(
            UniBulkCommitOutcomeUnknownError::new_err(msg),
            |_py, val| {
                val.setattr("load_id", load_id)?;
                val.setattr("reason", message)?;
                Ok(())
            },
        ),
        WriteStalled {
            l1_runs,
            hard_limit,
        } => fork_err_with(UniWriteStalledError::new_err(msg), |_py, val| {
            val.setattr("l1_runs", l1_runs)?;
            val.setattr("hard_limit", hard_limit)?;
            Ok(())
        }),
        EdgeEndpointViolation {
            edge_type,
            endpoint,
            labels,
            allowed,
        } => fork_err_with(UniEdgeEndpointError::new_err(msg), |py, val| {
            val.setattr("edge_type", edge_type)?;
            val.setattr("endpoint", endpoint)?;
            val.setattr("labels", pyo3::types::PyList::new(py, &labels)?)?;
            val.setattr("allowed", pyo3::types::PyList::new(py, &allowed)?)?;
            Ok(())
        }),
        EdgeIdentityChange {
            eid,
            stored,
            requested,
        } => fork_err_with(UniEdgeIdentityError::new_err(msg), |_py, val| {
            val.setattr("eid", eid)?;
            val.setattr("stored", stored)?;
            val.setattr("requested", requested)?;
            Ok(())
        }),
        ModelCalibrationNotRegistered {
            model,
            declared,
            registered,
        } => fork_err_with(
            UniModelCalibrationNotRegisteredError::new_err(msg),
            |_py, val| {
                val.setattr("model", model)?;
                val.setattr("declared", declared)?;
                val.setattr("registered", registered)?;
                Ok(())
            },
        ),
        ParameterMissing { names } => {
            fork_err_with(UniParameterMissingError::new_err(msg), |py, val| {
                val.setattr("names", pyo3::types::PyList::new(py, &names)?)?;
                Ok(())
            })
        }
        UncommittedWritesInTransaction { operation, reason } => {
            fork_err_with(UniUncommittedWritesError::new_err(msg), |_py, val| {
                val.setattr("operation", operation)?;
                val.setattr("reason", reason)?;
                Ok(())
            })
        }
        DeclaredTypeConflict { detail } => {
            fork_err_with(UniSchemaError::new_err(msg), |_py, val| {
                val.setattr("entity", detail.entity)?;
                val.setattr("property", detail.property)?;
                val.setattr("declared", detail.declared)?;
                val.setattr("count", detail.count)?;
                val.setattr("example_id", detail.example_id)?;
                val.setattr("example_value", detail.example_value)?;
                Ok(())
            })
        }
        PluginRefused { plugin, reason, .. } => {
            use uni_common::PluginRefusal as R;
            let err = match reason {
                R::InitFailed => UniPluginInitError::new_err(msg),
                R::InUse => UniPluginInUseError::new_err(msg),
                R::DependencyMissing => UniPluginDependencyError::new_err(msg),
                R::AbiUnsupported => UniPluginAbiError::new_err(msg),
                R::AlreadyInstalled
                | R::NotInstalled
                | R::ScopeUnsupported
                | R::SurfaceUnsupported
                | R::ManifestMismatch
                | R::GuestReload
                | R::TriggerPredicate
                | R::LimitAboveHost => UniPluginError::new_err(msg),
                // `PluginRefusal` is `#[non_exhaustive]`: the arm is required,
                // and the deny above fails clippy while a refusal is unnamed.
                _ => UniPluginError::new_err(msg),
            };
            fork_err_with(err, |_py, val| {
                val.setattr("plugin", plugin)?;
                val.setattr("reason", reason.as_str())?;
                Ok(())
            })
        }
        PluginLimitExceeded { plugin, limit, .. } => {
            fork_err_with(UniPluginLimitError::new_err(msg), |_py, val| {
                val.setattr("plugin", plugin)?;
                val.setattr("limit", limit.as_str())?;
                Ok(())
            })
        }
        // `UniError` is `#[non_exhaustive]`, so the arm is required; it
        // matches nothing while every variant is named above, which
        // `#[deny(clippy::wildcard_enum_match_arm)]` enforces.
        _ => UniError::new_err(msg),
    }
}

/// Helper: attach a single `name` attribute to a fork exception that
/// has no other payload. Reduces boilerplate for the simple variants.
fn fork_err_with_attrs<E: pyo3::PyTypeInfo>(msg: String, attrs: &[(&str, String)]) -> PyErr {
    let err = PyErr::new::<E, _>(msg);
    Python::attach(|py| {
        let val = err.value(py);
        for (name, v) in attrs {
            let _ = val.setattr(*name, v.clone());
        }
    });
    err
}

/// Helper: build a fork exception, then mutate its Python value to
/// attach typed payload attributes. Errors during setattr are
/// suppressed — they're impossible in practice (all attrs are simple
/// owned types) and panicking inside the conversion would be worse
/// than carrying a missing attribute.
fn fork_err_with<F>(err: PyErr, mutator: F) -> PyErr
where
    F: for<'py> FnOnce(Python<'py>, &Bound<'py, pyo3::exceptions::PyBaseException>) -> PyResult<()>,
{
    Python::attach(|py| {
        let val = err.value(py);
        let _ = mutator(py, val);
    });
    err
}

/// Convert an [`anyhow::Error`] into a Python exception.
///
/// Attempts to downcast to `UniError` first; falls back to `UniInternalError`.
pub fn anyhow_to_pyerr(e: anyhow::Error) -> PyErr {
    match e.downcast::<uni_common::UniError>() {
        Ok(uni_err) => uni_error_to_pyerr(uni_err),
        Err(e) => UniInternalError::new_err(e.to_string()),
    }
}

/// Convert the error of a Locy call into a Python exception.
///
/// Every call that compiles or runs a program ends here. A failed program is
/// `UniError::Query` in Rust, as a failed Cypher statement is; which of the two
/// it was is known only by the call. That includes the refusal of a statement
/// a session's program or an `ASSUME` body cannot contain. All other errors
/// (a limit, a missing parameter, a constraint) keep their own type.
pub fn locy_error_to_pyerr(e: uni_common::UniError) -> PyErr {
    match e {
        uni_common::UniError::Query { .. } if !uni_db::locy::is_compile_error(&e) => {
            UniLocyRuntimeError::new_err(e.to_string())
        }
        other => uni_error_to_pyerr(other),
    }
}

// ============================================================================
// Module registration
// ============================================================================

/// Register all exception types on the Python module.
pub fn register_exceptions(py: Python, m: &Bound<'_, PyModule>) -> PyResult<()> {
    // Each exception is registered under its own type name (via `stringify!`),
    // so the Python-visible attribute name always matches the Rust type.
    macro_rules! register {
        ($($ty:ident),+ $(,)?) => {
            $( m.add(stringify!($ty), py.get_type::<$ty>())?; )+
        };
    }

    register!(
        UniError,
        // Database lifecycle
        UniNotFoundError,
        UniDatabaseLockedError,
        // Schema
        UniSchemaError,
        UniLabelNotFoundError,
        UniEdgeTypeNotFoundError,
        UniPropertyNotFoundError,
        UniIndexNotFoundError,
        UniLabelAlreadyExistsError,
        UniEdgeTypeAlreadyExistsError,
        UniConstraintError,
        UniEdgeEndpointError,
        UniEdgeIdentityError,
        UniInvalidIdentifierError,
        // Query & parse
        UniParseError,
        UniQueryError,
        UniEphemeralWriteError,
        UniTriggerRejectedError,
        UniModelCalibrationNotRegisteredError,
        UniParameterMissingError,
        UniTypeError,
        // Transaction
        UniTransactionError,
        UniTransactionRollbackOnlyError,
        UniUncommittedWritesError,
        UniTransactionConflictError,
        UniTransactionAlreadyCompletedError,
        UniTransactionExpiredError,
        UniCommitTimeoutError,
        UniConstraintConflictError,
        UniLockTimeoutError,
        // Resource limits
        UniMemoryLimitExceededError,
        UniTimeoutError,
        UniWriteStalledError,
        UniRegexBacktrackLimitError,
        UniLocyIncompleteError,
        UniGraphComputeIncompleteError,
        // Access control
        UniReadOnlyError,
        UniStoreLockedError,
        UniStaleWalError,
        UniWriterFencedError,
        UniPermissionDeniedError,
        UniAuthorizationDeniedError,
        UniAuthenticationError,
        // Storage & I/O
        UniStorageError,
        UniIOError,
        UniInternalError,
        // Snapshot
        UniSnapshotNotFoundError,
        // Arguments
        UniInvalidArgumentError,
        // Concurrency
        UniWriteContextAlreadyActiveError,
        UniCancelledError,
        // Locy-specific
        UniStaleDerivedFactsError,
        UniRuleConflictError,
        UniHookRejectedError,
        UniLocyCompileError,
        UniLocyRuntimeError,
        // Fork lifecycle (Phase 4b)
        UniForkNotFoundError,
        UniForkNameInvalidError,
        UniForkAlreadyExistsError,
        UniForkInUseError,
        UniForkInflightTxError,
        UniForkHasChildrenError,
        UniForkTaggedError,
        UniForkDamagedError,
        UniForkSubtreeInUseError,
        UniRestoreBlockedByForksError,
        UniRestoreBlockedError,
        UniStoreRestoredError,
        UniPropertyChangeBlockedError,
        UniForkBudgetExceededError,
        UniForkCorruptRegistryError,
        UniForkLifecycleError,
        // Bulk load commit outcomes
        UniBulkCommitIncompleteError,
        UniBulkCommitOutcomeUnknownError,
        UniBulkLoadFailedError,
        UniBulkLoadBlockedByTriggerError,
        UniBulkLoadUnsupportedError,
        UniForkWritesNotYetSupportedError,
        // Plugin lifecycle
        UniPluginError,
        UniPluginInitError,
        UniPluginInUseError,
        UniPluginDependencyError,
        UniPluginAbiError,
        UniPluginLimitError,
    );

    Ok(())
}
