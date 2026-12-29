// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Synchronous Python API — `Database`, `Transaction`, and `LocyEngine`.

use crate::builders::SchemaBuilder;
use crate::convert;
use crate::core;
use crate::shared::{Shared, refuse_wait};
use crate::streams::{CURSOR_BUSY, CursorState};
use crate::types::*;
use ::uni_db::Uni;
use pyo3::prelude::*;
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

// ============================================================================
// QueryCursor (synchronous)
// ============================================================================

/// Cursor-based result streaming for large query result sets.
///
/// Implements Python's iterator protocol (`__iter__`/`__next__`) and context
/// manager protocol (`__enter__`/`__exit__`).  Rows are yielded one at a time
/// from the underlying batch stream.
///
/// Threads may share one cursor: their calls run one after the other, and each
/// row is returned once. A Python callback (a plugin function, a hook) does not
/// wait: its call raises `RuntimeError` while another one runs.
#[pyclass]
pub struct QueryCursor {
    state: Shared<CursorState>,
    #[pyo3(get)]
    columns: Vec<String>,
}

impl QueryCursor {
    pub(crate) fn new(cursor: core::QueryCursor) -> Self {
        Self {
            columns: cursor.columns().to_vec(),
            state: Shared::new(CursorState::new(cursor)),
        }
    }

    /// Takes up to `n` rows; fewer only when there are no more.
    fn next_rows(&self, py: Python<'_>, n: usize) -> PyResult<Vec<core::Row>> {
        self.state.with_or_refuse(py, CURSOR_BUSY, |state| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(state.next_rows(n))
                .map_err(crate::exceptions::uni_error_to_pyerr)
        })
    }
}

#[pymethods]
impl QueryCursor {
    /// Fetch a single row, or `None` if exhausted.
    fn fetch_one(&self, py: Python) -> PyResult<Option<Py<PyAny>>> {
        self.next_rows(py, 1)?
            .pop()
            .map(|row| convert::row_to_py(py, &row))
            .transpose()
    }

    /// Fetch up to `n` rows.
    #[pyo3(signature = (n))]
    fn fetch_many(&self, py: Python, n: usize) -> PyResult<Vec<Py<PyAny>>> {
        convert::rows_to_py(py, self.next_rows(py, n)?)
    }

    /// Fetch all remaining rows.
    fn fetch_all(&self, py: Python) -> PyResult<Vec<Py<PyAny>>> {
        convert::rows_to_py(py, self.next_rows(py, usize::MAX)?)
    }

    /// Close the cursor, releasing resources.
    ///
    /// Waits for a call of another thread that is reading.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.state.with_or_refuse(py, CURSOR_BUSY, |state| {
            state.close();
            Ok(())
        })
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python) -> PyResult<Option<Py<PyAny>>> {
        self.fetch_one(py)
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type=None, _exc_val=None, _exc_tb=None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<Py<PyAny>>,
        _exc_val: Option<Py<PyAny>>,
        _exc_tb: Option<Py<PyAny>>,
    ) -> PyResult<bool> {
        self.close(py)?;
        Ok(false) // don't suppress exceptions
    }
}

// ============================================================================
// Transaction
// ============================================================================

/// What the end of a transaction would wait for.
pub(crate) const STATEMENT_RUNNING: &str = "a statement of this transaction is still running";

/// The engine's transaction until it ends, and what its end waits for.
struct Live {
    tx: Arc<::uni_db::Transaction>,
    /// Cloned into every [`Statement`], so the last one to go closes `ended`.
    running: Sender<()>,
    ended: Receiver<()>,
}

/// The engine's transaction, on loan to one call.
///
/// The call keeps no borrow of the Python object while it runs, so another
/// thread can cancel or leave the transaction meanwhile.
pub(crate) struct Statement {
    // Before `_running`: fields are dropped in this order, so whoever sees the
    // channel closed finds the transaction unshared.
    tx: Arc<::uni_db::Transaction>,
    _running: Sender<()>,
}

impl Deref for Statement {
    type Target = ::uni_db::Transaction;

    fn deref(&self) -> &Self::Target {
        &self.tx
    }
}

/// A database transaction for atomic operations.
///
/// Wraps a Rust `Transaction` which provides ACID guarantees.
/// Use as a context manager for automatic rollback on error.
///
/// Threads may share one transaction. `commit()` and `rollback()` raise
/// `RuntimeError` while another thread runs a statement in it; leaving the
/// `with` block cancels that statement, waits for its end and rolls back. A
/// Python callback (a plugin function, a hook) cannot wait for a statement, so
/// leaving the block there raises `RuntimeError` too and changes nothing.
// Frozen: no method can borrow the object mutably, so none is refused because
// another one runs.
#[pyclass(frozen)]
pub struct Transaction {
    /// `None` once the transaction has ended or is being committed. Locked
    /// only to look or to take, never while the interpreter lock is released.
    live: Mutex<Option<Live>>,
}

/// The error of a call on a transaction that has ended.
fn already_completed() -> PyErr {
    crate::exceptions::UniTransactionAlreadyCompletedError::new_err("Transaction already completed")
}

impl Transaction {
    pub(crate) fn new(tx: ::uni_db::Transaction) -> Self {
        let (running, ended) = channel();
        Self {
            live: Mutex::new(Some(Live {
                tx: Arc::new(tx),
                running,
                ended,
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Option<Live>> {
        // Nothing panics while it is held.
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Borrows the engine's transaction for one call.
    ///
    /// # Errors
    ///
    /// Returns `UniTransactionAlreadyCompletedError` when the transaction has
    /// ended, or another thread is committing it.
    pub(crate) fn active(&self) -> PyResult<Statement> {
        let live = self.lock();
        let live = live.as_ref().ok_or_else(already_completed)?;
        Ok(Statement {
            tx: Arc::clone(&live.tx),
            _running: live.running.clone(),
        })
    }

    /// Takes the engine's transaction to commit it or roll it back.
    ///
    /// # Errors
    ///
    /// As [`Self::active`], and `RuntimeError` while a statement runs. That
    /// is refused, not awaited, for every caller alike.
    fn take_to_end(&self) -> PyResult<::uni_db::Transaction> {
        let mut slot = self.lock();
        let Live { tx, running, ended } = slot.take().ok_or_else(already_completed)?;
        Arc::try_unwrap(tx).map_err(|tx| {
            *slot = Some(Live { tx, running, ended });
            match refuse_wait(STATEMENT_RUNNING) {
                // In a callback, the advice to wait would be wrong.
                Err(refused) => refused,
                Ok(()) => pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "{STATEMENT_RUNNING}; wait for it, or stop it with cancel(), before you \
                     commit or roll back"
                )),
            }
        })
    }
}

#[pymethods]
impl Transaction {
    /// Execute a read query within this transaction.
    ///
    /// Returns a `QueryResult` with `.rows`, `.metrics`, `.warnings`, `.columns`.
    #[pyo3(signature = (cypher, params=None))]
    fn query(
        &self,
        py: Python,
        cypher: &str,
        params: Option<HashMap<String, Py<PyAny>>>,
    ) -> PyResult<crate::types::PyQueryResult> {
        let tx = self.active()?;
        let result = if let Some(p) = params {
            let mut builder = tx.query_with(cypher);
            for (k, v) in p {
                let val = convert::py_object_to_value(py, &v)?;
                builder = builder.param(&k, val);
            }
            py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(builder.fetch_all()))
                .map_err(crate::exceptions::uni_error_to_pyerr)?
        } else {
            py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(tx.query(cypher)))
                .map_err(crate::exceptions::uni_error_to_pyerr)?
        };
        convert::query_result_to_py_class(py, result)
    }

    /// Execute a mutation query within this transaction.
    #[pyo3(signature = (cypher, params=None))]
    fn execute(
        &self,
        py: Python,
        cypher: &str,
        params: Option<HashMap<String, Py<PyAny>>>,
    ) -> PyResult<PyExecuteResult> {
        let tx = self.active()?;
        let result = if let Some(p) = params {
            let mut builder = tx.execute_with(cypher);
            for (k, v) in p {
                let val = convert::py_object_to_value(py, &v)?;
                builder = builder.param(&k, val);
            }
            py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(builder.run()))
                .map_err(crate::exceptions::uni_error_to_pyerr)?
        } else {
            py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(tx.execute(cypher)))
                .map_err(crate::exceptions::uni_error_to_pyerr)?
        };
        convert::execute_result_to_py(py, result)
    }

    /// Evaluate a Locy program within this transaction.
    #[pyo3(signature = (program, params=None))]
    fn locy(
        &self,
        py: Python,
        program: &str,
        params: Option<HashMap<String, Py<PyAny>>>,
    ) -> PyResult<PyLocyResult> {
        let tx = self.active()?;
        // Release the GIL across `block_on`: the Locy executor may call
        // back into Python (e.g. a registered neural classifier). Holding
        // the GIL through tokio would deadlock the callback's reacquire.
        let result = if let Some(p) = params {
            let mut builder = tx.locy_with(program);
            for (k, v) in p {
                let val = convert::py_object_to_value(py, &v)?;
                builder = builder.param(&k, val);
            }
            py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(builder.run()))
                .map_err(crate::exceptions::locy_error_to_pyerr)?
        } else {
            py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(tx.locy(program)))
                .map_err(crate::exceptions::locy_error_to_pyerr)?
        };
        convert::locy_result_to_py_class(py, result)
    }

    /// Apply a DerivedFactSet to this transaction.
    ///
    /// Freshness is required: a commit between DERIVE evaluation and apply
    /// raises a stale-derived-facts error. Use `apply_with(...)` +
    /// `allow_stale()` / `max_version_gap(n)` to opt out.
    fn apply(&self, py: Python, derived: &Bound<'_, PyDerivedFactSet>) -> PyResult<PyApplyResult> {
        let tx = self.active()?;
        let dfs = PyDerivedFactSet::take(derived)?;
        let result = py
            .detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(tx.apply(dfs)))
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(convert::apply_result_to_py(result))
    }

    /// Access the transaction-scoped rule registry.
    fn rules(&self) -> PyResult<PyRuleRegistry> {
        let tx = self.active()?;
        Ok(PyRuleRegistry {
            registry: tx.rules().clone_registry_arc(),
            // Transaction-scoped rules are ephemeral.
            persister: None,
            plugins: tx.rules().clone_plugin_context(),
        })
    }

    /// Cancel in-progress operations.
    fn cancel(&self) -> PyResult<()> {
        let tx = self.active()?;
        tx.cancel();
        Ok(())
    }

    /// Prepare a Cypher query for repeated execution within this transaction.
    fn prepare(&self, py: Python<'_>, cypher: &str) -> PyResult<PyPreparedQuery> {
        let tx = self.active()?;
        let prepared = py
            .detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(tx.prepare(cypher)))
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(PyPreparedQuery {
            inner: std::sync::Arc::new(prepared),
        })
    }

    /// Prepare a Locy program for repeated execution within this transaction.
    fn prepare_locy(&self, py: Python<'_>, program: &str) -> PyResult<PyPreparedLocy> {
        let tx = self.active()?;
        let prepared = py
            .detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(tx.prepare_locy(program)))
            .map_err(crate::exceptions::locy_error_to_pyerr)?;
        Ok(PyPreparedLocy {
            inner: std::sync::Arc::new(prepared),
        })
    }

    /// Create a query builder for this transaction.
    fn query_with(slf: Py<Self>, cypher: &str) -> crate::builders::PyTxQueryBuilder {
        crate::builders::PyTxQueryBuilder {
            tx: slf,
            cypher: cypher.to_string(),
            params: HashMap::new(),
            timeout: None,
            max_memory: None,
            cancellation_token: None,
        }
    }

    /// Create an execute builder for this transaction.
    fn execute_with(slf: Py<Self>, cypher: &str) -> crate::builders::PyTxExecuteBuilder {
        crate::builders::PyTxExecuteBuilder {
            tx: slf,
            cypher: cypher.to_string(),
            params: HashMap::new(),
            timeout: None,
            max_memory: None,
            cancellation_token: None,
        }
    }

    /// Create a Locy builder for this transaction.
    fn locy_with(slf: Py<Self>, program: &str) -> crate::builders::PyTxLocyBuilder {
        crate::builders::PyTxLocyBuilder {
            tx: slf,
            program: program.to_string(),
            params: HashMap::new(),
            timeout: None,
            max_iterations: None,
            locy_config: None,
            cancellation_token: None,
            max_memory: None,
        }
    }

    /// Create an apply builder for this transaction.
    ///
    /// Defaults to fresh-required; chain `allow_stale()` or
    /// `max_version_gap(n)` to opt out.
    fn apply_with(
        slf: Py<Self>,
        derived: &Bound<'_, PyDerivedFactSet>,
    ) -> PyResult<crate::builders::PyApplyBuilder> {
        // Checked first: a refused call leaves the facts usable.
        slf.get().active()?;
        let dfs = PyDerivedFactSet::take(derived)?;
        Ok(crate::builders::PyApplyBuilder {
            tx: slf,
            derived: Some(dfs),
            allow_stale: false,
            max_version_gap: None,
        })
    }

    /// Commit the transaction, returning a CommitResult.
    fn commit(&self, py: Python<'_>) -> PyResult<PyCommitResult> {
        let tx = self.take_to_end()?;
        let result = py
            .detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(tx.commit()))
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(PyCommitResult::from(result))
    }

    /// Rollback the transaction.
    fn rollback(&self) -> PyResult<()> {
        let tx = self.take_to_end()?;
        tx.rollback();
        Ok(())
    }

    /// Get the transaction ID.
    fn id(&self) -> PyResult<String> {
        Ok(self.active()?.id().to_string())
    }

    /// Database version when this transaction was started.
    fn started_at_version(&self) -> PyResult<u64> {
        Ok(self.active()?.started_at_version())
    }

    /// Check if the transaction has uncommitted changes.
    fn is_dirty(&self) -> PyResult<bool> {
        Ok(self.active()?.is_dirty())
    }

    /// Check if the transaction has been completed (committed or rolled back).
    ///
    /// Also `True` while another thread commits it.
    fn is_completed(&self) -> bool {
        self.lock().is_none()
    }

    /// Get a cancellation token for this transaction.
    fn cancellation_token(&self) -> PyResult<crate::types::PyCancellationToken> {
        let tx = self.active()?;
        Ok(crate::types::PyCancellationToken {
            inner: tx.cancellation_token(),
        })
    }

    /// Create a bulk writer builder for high-throughput data ingestion.
    fn bulk_writer(slf: Py<Self>) -> TxBulkWriterBuilder {
        TxBulkWriterBuilder {
            tx: slf,
            defer_vector_indexes: None,
            defer_scalar_indexes: None,
            batch_size: None,
            async_indexes: false,
            validate_constraints: None,
            max_buffer_size_bytes: None,
            on_progress: None,
            skip_before_triggers: false,
        }
    }

    /// Create a streaming appender for the given label.
    fn appender(&self, label: &str) -> PyResult<crate::builders::StreamingAppender> {
        let tx = self.active()?;
        let builder = tx.appender(label);
        let appender = builder
            .build()
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(crate::builders::StreamingAppender {
            inner: Shared::new(Some(appender)),
        })
    }

    /// Create a configurable appender builder for the given label.
    fn appender_builder(slf: Py<Self>, label: &str) -> TxAppenderBuilder {
        TxAppenderBuilder {
            tx: slf,
            label: label.to_string(),
            batch_size: None,
            defer_vector_indexes: None,
            defer_scalar_indexes: None,
            max_buffer_size_bytes: None,
            skip_before_triggers: false,
        }
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Context manager exit — rolls back if not committed.
    ///
    /// Cancels a statement that another thread still runs, and waits for its
    /// end. Inside a Python callback that wait might never end, so there it
    /// raises `RuntimeError`, and the statement and the transaction go on.
    #[pyo3(signature = (_exc_type=None, _exc_val=None, _exc_tb=None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<Py<PyAny>>,
        _exc_val: Option<Py<PyAny>>,
        _exc_tb: Option<Py<PyAny>>,
    ) -> PyResult<bool> {
        // Taken first, so no further statement starts. The lock is released
        // at the end of the block, before the wait.
        let live = {
            let mut slot = self.lock();
            if slot
                .as_ref()
                .is_some_and(|live| Arc::strong_count(&live.tx) > 1)
            {
                refuse_wait(STATEMENT_RUNNING)?;
            }
            slot.take()
        };
        if let Some(Live { tx, running, ended }) = live {
            if Arc::strong_count(&tx) > 1 {
                tx.cancel();
                drop(running);
                // Nothing is ever sent: this returns when the last statement
                // has dropped its sender.
                py.detach(move || {
                    let _ = ended.recv();
                });
            }
            // Always the last holder here; if not, the drop rolls back.
            if let Some(tx) = Arc::into_inner(tx) {
                tx.rollback();
            }
        }
        Ok(false) // don't suppress exceptions
    }
}

// ============================================================================
// Transaction Bulk Writer Builder
// ============================================================================

/// Builder for configuring bulk data loading within a transaction.
#[pyclass(name = "TxBulkWriterBuilder")]
pub struct TxBulkWriterBuilder {
    tx: Py<Transaction>,
    defer_vector_indexes: Option<bool>,
    defer_scalar_indexes: Option<bool>,
    batch_size: Option<usize>,
    async_indexes: bool,
    validate_constraints: Option<bool>,
    max_buffer_size_bytes: Option<usize>,
    on_progress: Option<Py<PyAny>>,
    skip_before_triggers: bool,
}

#[pymethods]
impl TxBulkWriterBuilder {
    /// Defer the vector indexes of the loaded labels past commit (rebuilt
    /// on the background worker), or with `False` rebuild them at commit.
    /// Unset, follows `async_indexes`.
    fn defer_vector_indexes(mut slf: PyRefMut<'_, Self>, defer: bool) -> PyRefMut<'_, Self> {
        slf.defer_vector_indexes = Some(defer);
        slf
    }

    /// As `defer_vector_indexes`, for every non-vector index.
    fn defer_scalar_indexes(mut slf: PyRefMut<'_, Self>, defer: bool) -> PyRefMut<'_, Self> {
        slf.defer_scalar_indexes = Some(defer);
        slf
    }

    fn batch_size(mut slf: PyRefMut<'_, Self>, size: usize) -> PyRefMut<'_, Self> {
        slf.batch_size = Some(size);
        slf
    }

    fn async_indexes(mut slf: PyRefMut<'_, Self>, async_: bool) -> PyRefMut<'_, Self> {
        slf.async_indexes = async_;
        slf
    }

    fn validate_constraints(mut slf: PyRefMut<'_, Self>, validate: bool) -> PyRefMut<'_, Self> {
        slf.validate_constraints = Some(validate);
        slf
    }

    fn max_buffer_size_bytes(mut slf: PyRefMut<'_, Self>, size: usize) -> PyRefMut<'_, Self> {
        slf.max_buffer_size_bytes = Some(size);
        slf
    }

    fn on_progress(mut slf: PyRefMut<'_, Self>, callback: Py<PyAny>) -> PyRefMut<'_, Self> {
        slf.on_progress = Some(callback);
        slf
    }

    /// Load even though a synchronous before-mutation or before-commit trigger
    /// subscribes to what the load writes, without running that trigger.
    ///
    /// A bulk load's events are emitted after it is visible, too late for a
    /// before-trigger to veto it, so by default such a load is refused with
    /// `UniError`. With `True` it proceeds; after-phase triggers and CDC still
    /// receive its events.
    fn skip_before_triggers(mut slf: PyRefMut<'_, Self>, skip: bool) -> PyRefMut<'_, Self> {
        slf.skip_before_triggers = skip;
        slf
    }

    fn build(&self, py: Python) -> PyResult<crate::builders::BulkWriter> {
        let tx = self.tx.get().active()?;
        let mut builder = tx.bulk_writer();
        builder = builder
            .async_indexes(self.async_indexes)
            .skip_before_triggers(self.skip_before_triggers);
        crate::apply_opt!(builder, self.defer_vector_indexes, defer_vector_indexes);
        crate::apply_opt!(builder, self.defer_scalar_indexes, defer_scalar_indexes);
        crate::apply_opt!(builder, self.batch_size, batch_size);
        crate::apply_opt!(builder, self.validate_constraints, validate_constraints);
        crate::apply_opt!(builder, self.max_buffer_size_bytes, max_buffer_size_bytes);
        if let Some(ref callback) = self.on_progress {
            builder = builder.on_progress(convert::make_progress_callback(callback.clone_ref(py)));
        }
        let real_writer = builder
            .build()
            .map_err(crate::exceptions::anyhow_to_pyerr)?;
        let load_id = real_writer.load_id().to_string();
        Ok(crate::builders::BulkWriter {
            inner: Shared::new(crate::builders::BulkWriterState::new(real_writer)),
            load_id,
        })
    }
}

// ============================================================================
// Transaction Appender Builder
// ============================================================================

/// Builder for configuring a StreamingAppender within a transaction.
#[pyclass(name = "TxAppenderBuilder")]
pub struct TxAppenderBuilder {
    tx: Py<Transaction>,
    label: String,
    batch_size: Option<usize>,
    defer_vector_indexes: Option<bool>,
    defer_scalar_indexes: Option<bool>,
    max_buffer_size_bytes: Option<usize>,
    skip_before_triggers: bool,
}

#[pymethods]
impl TxAppenderBuilder {
    fn batch_size(mut slf: PyRefMut<'_, Self>, size: usize) -> PyRefMut<'_, Self> {
        slf.batch_size = Some(size);
        slf
    }

    /// Defer the label's vector indexes past `finish()`; unset, they are
    /// rebuilt before `finish()` returns.
    fn defer_vector_indexes(mut slf: PyRefMut<'_, Self>, defer: bool) -> PyRefMut<'_, Self> {
        slf.defer_vector_indexes = Some(defer);
        slf
    }

    /// As `defer_vector_indexes`, for every non-vector index.
    fn defer_scalar_indexes(mut slf: PyRefMut<'_, Self>, defer: bool) -> PyRefMut<'_, Self> {
        slf.defer_scalar_indexes = Some(defer);
        slf
    }

    fn max_buffer_size_bytes(mut slf: PyRefMut<'_, Self>, size: usize) -> PyRefMut<'_, Self> {
        slf.max_buffer_size_bytes = Some(size);
        slf
    }

    /// Load even though a synchronous before-mutation or before-commit trigger
    /// subscribes to what the load writes, without running that trigger.
    ///
    /// A bulk load's events are emitted after it is visible, too late for a
    /// before-trigger to veto it, so by default such a load is refused with
    /// `UniError`. With `True` it proceeds; after-phase triggers and CDC still
    /// receive its events.
    fn skip_before_triggers(mut slf: PyRefMut<'_, Self>, skip: bool) -> PyRefMut<'_, Self> {
        slf.skip_before_triggers = skip;
        slf
    }

    fn build(&self) -> PyResult<crate::builders::StreamingAppender> {
        let tx = self.tx.get().active()?;
        let mut builder = tx
            .appender(&self.label)
            .skip_before_triggers(self.skip_before_triggers);
        crate::apply_opt!(builder, self.batch_size, batch_size);
        crate::apply_opt!(builder, self.defer_vector_indexes, defer_vector_indexes);
        crate::apply_opt!(builder, self.defer_scalar_indexes, defer_scalar_indexes);
        crate::apply_opt!(builder, self.max_buffer_size_bytes, max_buffer_size_bytes);
        let appender = builder
            .build()
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(crate::builders::StreamingAppender {
            inner: Shared::new(Some(appender)),
        })
    }
}

/// Marshal a WASM / Extism `LoadOutcome` into the dict shape the Python
/// plugin-load APIs return (the WASM/Extism outcomes already carry
/// `Vec<String>` capability lists, so no `Debug`-formatting is needed).
#[cfg(any(feature = "wasm-plugins", feature = "extism-plugins"))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn wasm_outcome_to_pydict(
    py: Python<'_>,
    plugin_id: String,
    version: String,
    scalars_registered: Vec<String>,
    aggregates_registered: Vec<String>,
    procedures_registered: Vec<String>,
    algorithms_registered: Vec<String>,
    effective_capabilities: Vec<String>,
    denied_capabilities: Vec<String>,
    limits: &uni_common::PluginLimits,
) -> PyResult<Py<PyAny>> {
    let dict = pyo3::types::PyDict::new(py);
    dict.set_item("plugin_id", plugin_id)?;
    dict.set_item("version", version)?;
    dict.set_item("scalars_registered", scalars_registered)?;
    dict.set_item("aggregates_registered", aggregates_registered)?;
    dict.set_item("procedures_registered", procedures_registered)?;
    dict.set_item("algorithms_registered", algorithms_registered)?;
    dict.set_item("effective_capabilities", effective_capabilities)?;
    dict.set_item("denied_capabilities", denied_capabilities)?;
    dict.set_item("limits", crate::convert::plugin_limits_to_py(py, limits)?)?;
    Ok(dict.into())
}

// ============================================================================
// Database (main entry point)
// ============================================================================

/// Main entry point for the Uni embedded graph database.
#[pyclass(name = "Uni")]
pub struct Database {
    pub(crate) inner: Arc<Uni>,
}

#[pymethods]
impl Database {
    // ========================================================================
    // Static Factory Methods
    // ========================================================================

    /// Open or create a database at the given path.
    #[staticmethod]
    fn open(py: Python<'_>, path: &str) -> PyResult<Self> {
        let uni = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime()
                    .block_on(async { Uni::open(path).build().await })
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(Database {
            inner: Arc::new(uni),
        })
    }

    /// Create a temporary in-memory database.
    #[staticmethod]
    fn temporary(py: Python<'_>) -> PyResult<Self> {
        let uni = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime()
                    .block_on(async { Uni::temporary().build().await })
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(Database {
            inner: Arc::new(uni),
        })
    }

    /// Create an in-memory database (alias for temporary).
    #[staticmethod]
    fn in_memory(py: Python<'_>) -> PyResult<Self> {
        Self::temporary(py)
    }

    /// Create a new database. Fails if it already exists.
    #[staticmethod]
    fn create(py: Python<'_>, path: &str) -> PyResult<Self> {
        let uni = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime()
                    .block_on(async { Uni::create(path).build().await })
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(Database {
            inner: Arc::new(uni),
        })
    }

    /// Open an existing database. Fails if it does not exist.
    #[staticmethod]
    fn open_existing(py: Python<'_>, path: &str) -> PyResult<Self> {
        let uni = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime()
                    .block_on(async { Uni::open_existing(path).build().await })
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(Database {
            inner: Arc::new(uni),
        })
    }

    /// Return a DatabaseBuilder for advanced configuration.
    #[staticmethod]
    fn builder() -> crate::builders::DatabaseBuilder {
        crate::builders::DatabaseBuilder::temporary()
    }

    // ========================================================================
    // Context Manager
    // ========================================================================

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    #[pyo3(signature = (_exc_type=None, _exc_val=None, _exc_tb=None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: Option<Py<PyAny>>,
        _exc_val: Option<Py<PyAny>>,
        _exc_tb: Option<Py<PyAny>>,
    ) -> PyResult<bool> {
        // Shutdown on exit. A failure (a final flush that did not reach
        // storage, say) is raised when the block itself succeeded; when it is
        // already raising, that exception propagates and the failure is
        // logged, so it does not replace the one the caller is handling.
        match self.shutdown(py) {
            Err(e) if _exc_type.is_none() => Err(e),
            Err(e) => {
                crate::exceptions::warn_shutdown_failed(py, &e);
                Ok(false)
            }
            Ok(()) => Ok(false),
        }
    }

    fn __repr__(&self) -> String {
        "Uni(open)".to_string()
    }

    /// The filesystem path or URI backing this database.
    ///
    /// For a `temporary()` / `in_memory()` database this is the `uni_mem_*`
    /// scratch directory. Exposed so a caller who never reaches the
    /// context-manager teardown can still account for the directory — without
    /// it there is no way to discover the path short of globbing `$TMPDIR`,
    /// which is unsafe when another process owns one.
    #[getter]
    fn uri(&self) -> String {
        self.inner.uri().to_string()
    }

    /// Flush all uncommitted changes to persistent storage.
    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(core::flush_core(&self.inner))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(())
    }

    // ========================================================================
    // Schema Methods
    // ========================================================================

    /// Create a schema builder.
    fn schema(&self) -> SchemaBuilder {
        SchemaBuilder {
            inner: self.inner.clone(),
            pending_labels: Vec::new(),
            pending_edge_types: Vec::new(),
            pending_properties: Vec::new(),
            pending_indexes: Vec::new(),
            pending_constraints: Vec::new(),
        }
    }

    /// Check if a label exists.
    fn label_exists(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::label_exists_core(&self.inner, name))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Check if an edge type exists.
    fn edge_type_exists(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::edge_type_exists_core(&self.inner, name))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Get all label names.
    fn list_labels(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(core::list_labels_core(&self.inner))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Get all edge type names.
    fn list_edge_types(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::list_edge_types_core(&self.inner))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Get detailed information about a label.
    fn get_label_info(&self, py: Python<'_>, name: &str) -> PyResult<Option<LabelInfo>> {
        let info = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime()
                    .block_on(core::get_label_info_core(&self.inner, name))
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;

        Ok(info.map(LabelInfo::from))
    }

    /// Get detailed information about an edge type.
    fn get_edge_type_info(
        &self,
        py: Python<'_>,
        name: &str,
    ) -> PyResult<Option<crate::types::EdgeTypeInfo>> {
        let info = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime()
                    .block_on(core::get_edge_type_info_core(&self.inner, name))
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;

        Ok(info.map(crate::types::EdgeTypeInfo::from))
    }

    /// Load schema from a JSON file.
    fn load_schema(&self, py: Python<'_>, path: &str) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::load_schema_core(&self.inner, path))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Save schema to a JSON file.
    fn save_schema(&self, py: Python<'_>, path: &str) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::save_schema_core(&self.inner, path))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Whether the bulk load `load_id` was applied (reached its commit point).
    ///
    /// `True`: its rows are visible, or the next open completes it -- do not
    /// retry it. `False`: nothing of it is or will be visible; retrying is
    /// safe. Raises `UniInvalidArgumentError` for a string that is not a load
    /// id.
    fn bulk_load_applied(&self, py: Python<'_>, load_id: &str) -> PyResult<bool> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(self.inner.bulk_load_applied(load_id))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    // ========================================================================
    // Plugin Methods
    // ========================================================================

    /// Load a Rhai-script plugin from source text.
    ///
    /// `script` is the Rhai source; the script must export a
    /// `uni_manifest()` function returning a map declaring its scalar /
    /// aggregate / procedure entries (see proposal §5.6).
    ///
    /// `grants` is a list of capability variant names the host is
    /// willing to give the plugin. Recognised values:
    /// `"ScalarFn"`, `"AggregateFn"`, `"Procedure"`, `"Filesystem"`,
    /// `"Network"`, `"HostQuery"`, `"Kms"`, `"Secret"`. Pattern-
    /// narrowed grants (specific paths / URLs) are not yet exposed
    /// from Python; the variant grant gives the script's host fns
    /// permission to call out, and the host's runtime enforcement
    /// (e.g., glob validation) is unchanged.
    ///
    /// `limits` is a dict of what each call of the plugin may use, with the
    /// keys of the `plugin_limits` config: `call_timeout` (seconds or a
    /// `timedelta`), `fuel_per_call` (script operations), `max_memory_bytes`,
    /// `max_output_bytes`, `max_call_depth` and `max_concurrent_calls`. One
    /// left out has the runtime's default; the script's manifest may ask for
    /// less and is refused when it asks for more. A quota named in `grants`
    /// (`"FuelPerCall"`) stands for that default.
    ///
    /// Returns a dict with keys `plugin_id`, `version`,
    /// `scalars_registered`, `aggregates_registered`,
    /// `procedures_registered`, `denied_capabilities` and `limits` (those in
    /// force).
    #[pyo3(signature = (script, grants=None, limits=None))]
    fn load_rhai_plugin(
        &self,
        py: Python<'_>,
        script: &str,
        grants: Option<Vec<String>>,
        limits: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let cap_set = crate::builders::build_capability_set(
            py,
            uni_plugin::limits::GuestRuntime::Rhai,
            grants,
            limits.as_ref(),
        )?;

        let mut loader = uni_plugin_rhai::RhaiLoader::new();
        uni_plugin_rhai::host_fn_impls::register_default_host_fns(&mut loader);
        let outcome = self
            .inner
            .load_rhai_plugin(&loader, script, &cap_set)
            .map_err(crate::exceptions::uni_error_to_pyerr)?;

        let dict = pyo3::types::PyDict::new(py);
        dict.set_item("plugin_id", outcome.plugin_id.as_str())?;
        dict.set_item("version", outcome.version)?;
        dict.set_item("scalars_registered", outcome.scalars_registered)?;
        dict.set_item("aggregates_registered", outcome.aggregates_registered)?;
        dict.set_item("procedures_registered", outcome.procedures_registered)?;
        dict.set_item("algorithms_registered", outcome.algorithms_registered)?;
        let denied: Vec<String> = outcome
            .denied_capabilities
            .iter()
            .map(|c| format!("{c:?}"))
            .collect();
        dict.set_item("denied_capabilities", denied)?;
        let limits = outcome.runtime.limits.in_force();
        dict.set_item("limits", crate::convert::plugin_limits_to_py(py, &limits)?)?;
        Ok(dict.into())
    }

    /// Load a WASM Component Model plugin from raw bytes.
    ///
    /// Thin passthrough to [`Uni::load_wasm_component`](uni_db::Uni). `grants`
    /// uses the same variant names as [`Self::load_rhai_plugin`]
    /// (`ScalarFn` / `AggregateFn` / `Procedure` / `Filesystem` / `Network`
    /// / `HostQuery` / `Kms` / `Secret`) and drives both the surface
    /// registration gate and the host-fn grant set. Defaults to
    /// scalar / aggregate / procedure when omitted.
    ///
    /// Returns a dict with `plugin_id`, `version`, `scalars_registered`,
    /// `aggregates_registered`, `procedures_registered`, `algorithms_registered`,
    /// `effective_capabilities`, `denied_capabilities`, `limits`. `limits` is
    /// as in [`Self::load_rhai_plugin`], except that WebAssembly cannot be held
    /// to `max_call_depth`.
    #[cfg(feature = "wasm-plugins")]
    #[pyo3(signature = (wasm_bytes, grants=None, limits=None))]
    fn load_wasm_component(
        &self,
        py: Python<'_>,
        wasm_bytes: &[u8],
        grants: Option<Vec<String>>,
        limits: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        // `cap_set` is the rich capability set derived from `grants` (names →
        // attenuated `Capability`; None → default scalar/agg/proc). It drives
        // both the registration gate and the guest host-fn grant set.
        let cap_set = crate::builders::build_capability_set(
            py,
            uni_plugin::limits::GuestRuntime::Wasm,
            grants,
            limits.as_ref(),
        )?;
        // Wire a fresh GraphCompute registry so guest `algorithm` entries that
        // drive `host-graph` kernels can register; harmless for scalar-only
        // plugins (the registry is touched only when an algorithm is present).
        let loader = uni_plugin_wasm::WasmLoader::new().with_graph(std::sync::Arc::new(
            uni_plugin_builtin::algorithms::graph_compute::GraphComputeRegistry::new(),
        ));
        let outcome = self
            .inner
            .load_wasm_component(&loader, wasm_bytes, &cap_set, &cap_set)
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        wasm_outcome_to_pydict(
            py,
            outcome.plugin_id,
            outcome.version,
            outcome.scalars_registered,
            outcome.aggregates_registered,
            outcome.procedures_registered,
            outcome.algorithms_registered,
            outcome.effective_capabilities,
            outcome.denied_capabilities,
            &outcome.limits,
        )
    }

    /// Load an Extism WASM plugin from raw bytes.
    ///
    /// Thin passthrough to [`Uni::load_wasm_extism`](uni_db::Uni); see
    /// [`Self::load_wasm_component`] for the `grants` and return shape.
    /// Extism host-grant-backed host functions require registered
    /// implementations on the loader; this v1 wrapper covers surface-grant
    /// plugins (scalar / aggregate / procedure).
    #[cfg(feature = "extism-plugins")]
    #[pyo3(signature = (wasm_bytes, grants=None, limits=None))]
    fn load_wasm_extism(
        &self,
        py: Python<'_>,
        wasm_bytes: &[u8],
        grants: Option<Vec<String>>,
        limits: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let cap_set = crate::builders::build_capability_set(
            py,
            uni_plugin::limits::GuestRuntime::Extism,
            grants,
            limits.as_ref(),
        )?;
        let mut loader = uni_plugin_extism::ExtismLoader::new();
        uni_plugin_extism::register_default_host_svc(&mut loader);
        // Wire a fresh GraphCompute registry so guest `algorithm` entries that
        // drive `uni_graph_call` can register; harmless for scalar-only plugins.
        let loader = loader.with_graph(std::sync::Arc::new(
            uni_plugin_builtin::algorithms::graph_compute::GraphComputeRegistry::new(),
        ));
        let outcome = self
            .inner
            .load_wasm_extism(&loader, wasm_bytes, &cap_set, &cap_set)
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        wasm_outcome_to_pydict(
            py,
            outcome.plugin_id,
            outcome.version,
            outcome.scalars_registered,
            outcome.aggregates_registered,
            outcome.procedures_registered,
            outcome.algorithms_registered,
            outcome.effective_capabilities,
            outcome.denied_capabilities,
            &outcome.limits,
        )
    }

    // ========================================================================
    // Session Methods
    // ========================================================================

    /// Create a new session.
    ///
    /// Sessions are the primary scope for reads and the factory for transactions.
    fn session(&self) -> crate::builders::Session {
        crate::builders::Session {
            inner: self.inner.session(),
            pending_plugin_builder: uni_plugin_pyo3::ManifestBuilder::new(),
        }
    }

    /// Create a session template builder for pre-configured session factories.
    fn session_template(&self) -> crate::builders::SessionTemplateBuilder {
        crate::builders::SessionTemplateBuilder {
            inner: Some(self.inner.session_template()),
        }
    }

    /// Access the rule registry for managing pre-compiled Locy rules.
    fn rules(&self) -> PyRuleRegistry {
        PyRuleRegistry {
            registry: self.inner.rules().clone_registry_arc(),
            persister: self.inner.rules().clone_persister_arc(),
            plugins: self.inner.rules().clone_plugin_context(),
        }
    }

    /// Get a Xervo facade for embedding and generation operations.
    fn xervo(&self) -> PyResult<Xervo> {
        Ok(Xervo {
            inner: self.inner.clone(),
        })
    }

    // -----------------------------------------------------------------------
    // Snapshot management
    // -----------------------------------------------------------------------

    /// Create a point-in-time snapshot. Returns the snapshot ID.
    fn create_snapshot(&self, py: Python<'_>, name: &str) -> PyResult<String> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::create_snapshot_core(&self.inner, name))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// List all available snapshots.
    fn list_snapshots(&self, py: Python) -> PyResult<Vec<crate::types::SnapshotInfo>> {
        let manifests = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime()
                    .block_on(core::list_snapshots_core(&self.inner))
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        manifests
            .into_iter()
            .map(|m| convert::snapshot_manifest_to_py(py, m))
            .collect()
    }

    /// Restore the database to a specific snapshot.
    fn restore_snapshot(&self, py: Python<'_>, snapshot_id: &str) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::restore_snapshot_core(&self.inner, snapshot_id))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Delete a snapshot: its restore point, names and manifest, and the
    /// pins on its storage versions, which compaction then reclaims.
    fn delete_snapshot(&self, py: Python<'_>, snapshot_id: &str) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::delete_snapshot_core(&self.inner, snapshot_id))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    // -----------------------------------------------------------------------
    // Fork management (Phase 4b)
    // -----------------------------------------------------------------------

    /// List all currently-Active forks across the database.
    ///
    /// Lists forks created through **this** handle. The fork registry is
    /// cached per handle, so a fork created by a different `Uni`/`AsyncUni`
    /// on the same store is omitted -- silently, as a shorter list rather
    /// than an error. Multi-handle fork administration is unsupported; see
    /// the `Uni::list_forks` rustdoc. Note schema and property reads do not
    /// share this limitation.
    fn list_forks(&self, py: Python<'_>) -> Vec<crate::types::PyForkInfo> {
        py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(self.inner.list_forks()))
            .into_iter()
            .map(crate::types::PyForkInfo::from_rust)
            .collect()
    }

    /// Look up a single fork by name. Returns `None` if the fork
    /// doesn't exist (rather than raising `UniForkNotFoundError` —
    /// matches the typical Python `dict.get`-style ergonomics).
    fn fork_info(&self, py: Python<'_>, name: &str) -> PyResult<Option<crate::types::PyForkInfo>> {
        match py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(self.inner.fork_info(name))
        }) {
            Ok(info) => Ok(Some(crate::types::PyForkInfo::from_rust(info))),
            Err(uni_common::UniError::ForkNotFound { .. }) => Ok(None),
            Err(e) => Err(crate::exceptions::uni_error_to_pyerr(e)),
        }
    }

    /// Check that forks find the files they inherited.
    ///
    /// Checks the fork `name`, or every active fork, and returns one
    /// `ForkCheck` each, by name. Opens no fork, reads no rows and changes
    /// nothing. Raises `UniForkNotFoundError` if there is no active fork
    /// `name`.
    #[pyo3(signature = (name = None))]
    fn check_forks(
        &self,
        py: Python<'_>,
        name: Option<&str>,
    ) -> PyResult<Vec<crate::types::PyForkCheck>> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(self.inner.check_forks(name))
        })
        .map(|checks| {
            checks
                .into_iter()
                .map(crate::types::PyForkCheck::from_rust)
                .collect()
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Drop a fork.
    ///
    /// Errors with `UniForkInUseError`, `UniForkInflightTxError`, or
    /// `UniForkHasChildrenError` (use `drop_fork_cascade` for the last).
    fn drop_fork(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(self.inner.drop_fork(name)))
            .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Drop a fork and every descendant in its subtree.
    ///
    /// Pre-validates the whole subtree for live sessions / open
    /// transactions before tombstoning anything.
    fn drop_fork_cascade(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(self.inner.drop_fork_cascade(name))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Tag a fork with a Lance tag (GC-exempt; survives drop).
    fn tag_fork(&self, py: Python<'_>, fork_name: &str, tag: &str) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(self.inner.tag_fork(fork_name, tag))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Remove a previously-applied tag from a fork. Idempotent per dataset.
    fn untag_fork(&self, py: Python<'_>, fork_name: &str, tag: &str) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(self.inner.untag_fork(fork_name, tag))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// List the unique user-visible tag names applied to this fork.
    fn list_fork_tags(&self, py: Python<'_>, fork_name: &str) -> PyResult<Vec<String>> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(self.inner.list_fork_tags(fork_name))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    // -----------------------------------------------------------------------
    // Fork diff & promote (Phase 7 — Phase 6/6b feature surface)
    // -----------------------------------------------------------------------

    /// Structural diff between primary and a named fork.
    ///
    /// Returns a `ForkDiff` describing the rows the fork has that
    /// primary doesn't (`added`), the rows primary has that the fork
    /// has dropped (`deleted`), and the rows with matching UID and
    /// differing properties (`changed`).
    fn diff_fork_primary(
        &self,
        py: Python<'_>,
        fork_name: &str,
    ) -> PyResult<crate::types::PyForkDiff> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(self.inner.diff_fork_primary(fork_name))
        })
        .map(crate::types::PyForkDiff::from_rust)
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Structural diff between two named forks. `diff(a, b)` is the
    /// delta that, if applied to `a`, produces `b`.
    fn diff_forks(&self, py: Python<'_>, a: &str, b: &str) -> PyResult<crate::types::PyForkDiff> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(self.inner.diff_forks(a, b))
        })
        .map(crate::types::PyForkDiff::from_rust)
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Promote matched fork rows onto primary.
    ///
    /// `patterns` is a list of `PromotePattern` objects built via
    /// `PromotePattern.label(...)` or `PromotePattern.edge_type(...)`.
    /// All inserts run in a single primary transaction that commits
    /// at the end.
    fn promote_from_fork(
        &self,
        py: Python<'_>,
        fork_name: &str,
        patterns: Vec<crate::types::PyPromotePattern>,
    ) -> PyResult<crate::types::PyPromoteReport> {
        let rust_patterns: Vec<uni_db::PromotePattern> =
            patterns.into_iter().map(|p| p.inner).collect();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(self.inner.promote_from_fork(fork_name, &rust_patterns))
        })
        .map(crate::types::PyPromoteReport::from_rust)
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Promote matched fork rows onto primary with explicit merge options.
    ///
    /// `options` is a `PromoteOptions` (enable `upsert` to update existing
    /// primary vertices in place by `(label, ext_id)`, or
    /// `delete_promotion` to also propagate fork deletions and surface
    /// conflicts). The default options reproduce `promote_from_fork`.
    fn promote_from_fork_with_options(
        &self,
        py: Python<'_>,
        fork_name: &str,
        patterns: Vec<crate::types::PyPromotePattern>,
        options: crate::types::PyPromoteOptions,
    ) -> PyResult<crate::types::PyPromoteReport> {
        let rust_patterns: Vec<uni_db::PromotePattern> =
            patterns.into_iter().map(|p| p.inner).collect();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(
                self.inner.promote_from_fork_with_options(
                    fork_name,
                    &rust_patterns,
                    &options.inner,
                ),
            )
        })
        .map(crate::types::PyPromoteReport::from_rust)
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Access compaction operations.
    fn compaction(&self) -> PyCompaction {
        PyCompaction {
            inner: self.inner.clone(),
        }
    }

    /// Access index management operations.
    fn indexes(&self) -> PyIndexes {
        PyIndexes {
            inner: self.inner.clone(),
        }
    }

    /// Shut the database down: flush, stop background tasks, release the store.
    ///
    /// Waits for every background task to stop, then gives up the writer lock
    /// or lease, so another handle can open the store for writing at once.
    /// Raises if the final flush failed (its commits are then only in the
    /// WAL; on a hybrid store, in this host's local WAL), after the tasks have
    /// stopped and the store was released.
    fn shutdown(&self, py: Python<'_>) -> PyResult<()> {
        // Really shut down, rather than flushing and calling it one. Flushing
        // left the background tasks running and the teardown to `Drop` at GC
        // time, which only *signals* them — so a temporary database's scratch
        // directory was removed while writers were still finishing and survived
        // a few percent of the time. `shutdown_in_place` awaits them first.
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(self.inner.shutdown_in_place())
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Get database-wide metrics.
    fn metrics(&self, py: Python) -> PyResult<crate::types::PyDatabaseMetrics> {
        let m = self.inner.metrics();
        convert::database_metrics_to_py(py, m)
    }

    /// Get the current database configuration as a dict.
    fn config(&self, py: Python) -> PyResult<Py<pyo3::PyAny>> {
        convert::uni_config_to_py(py, self.inner.config())
    }

    /// Get the configured write lease, if any.
    fn write_lease(&self) -> Option<crate::types::PyWriteLease> {
        self.inner.write_lease().map(convert::write_lease_to_py)
    }

    /// The triggers that did not fire for the commits this open recovered
    /// from the write-ahead log, each as a dict with `trigger`, `reason` and
    /// `recovered_commits`.
    fn recovery_trigger_skips(&self, py: Python<'_>) -> PyResult<Vec<Py<PyAny>>> {
        self.inner
            .recovery_trigger_skips()
            .into_iter()
            .map(|skip| {
                let d = pyo3::types::PyDict::new(py);
                d.set_item("trigger", skip.trigger)?;
                d.set_item("reason", skip.reason)?;
                d.set_item("recovered_commits", skip.recovered_commits)?;
                Ok(d.into_any().unbind())
            })
            .collect()
    }

    /// Number of tracked background tasks currently attached to the database.
    fn background_task_count(&self) -> usize {
        self.inner.background_task_count()
    }

    /// Register a Python source plugin for all sessions of this database.
    #[pyo3(signature = (module_src, module_name, grants=None, limits=None))]
    fn load_python_plugin(
        &self,
        py: Python<'_>,
        module_src: &str,
        module_name: &str,
        grants: Option<Vec<String>>,
        limits: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let caps = crate::builders::build_capability_set(
            py,
            uni_plugin::limits::GuestRuntime::Python,
            grants,
            limits.as_ref(),
        )?;
        let loader = uni_plugin_pyo3::PythonPluginLoader::with_default_plugin_id(module_name);
        let outcome = self
            .inner
            .load_python_plugin(py, &loader, module_src, module_name, &caps)
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        crate::builders::load_outcome_to_pydict(py, &outcome)
    }

    /// The plugins installed on this database, in install order.
    ///
    /// Lists plugins loaded with ``load_python_plugin``, ``load_rhai_plugin``,
    /// ``load_wasm_component`` and ``load_wasm_extism`` (and native plugins
    /// installed from Rust), as ``(plugin_id, generation, state)`` tuples.
    fn plugins(&self) -> Vec<(String, u64, String)> {
        core::plugins_core(&self.inner)
    }

    /// Unload the installed plugin ``plugin_id``.
    ///
    /// Its functions and procedures stop resolving. Raises
    /// ``UniPluginError`` (reason ``not_installed``) for an unknown id and
    /// ``UniPluginInUseError`` while another installed plugin depends on it.
    fn remove_plugin(&self, py: Python<'_>, plugin_id: &str) -> PyResult<()> {
        py.detach(|| core::remove_plugin_core(&self.inner, plugin_id))
            .map_err(crate::exceptions::uni_error_to_pyerr)
    }
}

// ============================================================================
// Xervo (synchronous)
// ============================================================================

/// Synchronous facade for Uni-Xervo embedding and generation.
#[pyclass]
pub struct Xervo {
    inner: Arc<Uni>,
}

#[pymethods]
impl Xervo {
    /// Check if Xervo (embedding/generation) is available for this database.
    fn is_available(&self) -> bool {
        self.inner.xervo().is_available()
    }

    /// Return this database's Xervo runtime handle for sharing, if configured.
    ///
    /// Pass the result to another builder's ``xervo_runtime()`` to open a second
    /// database over the same loaded models instead of a second copy of the
    /// weights. Returns ``None`` exactly when :meth:`is_available` is ``False``.
    fn raw_runtime(&self) -> Option<crate::types::PyModelRuntime> {
        // `xervo()` returns a temporary and `raw_runtime()` borrows from it, so
        // the facade must outlive the borrow (E0716).
        let xervo = self.inner.xervo();
        xervo
            .raw_runtime()
            .cloned()
            .map(|inner| crate::types::PyModelRuntime { inner })
    }

    /// Embed texts using a configured model alias. Returns a list of float vectors.
    fn embed(&self, py: Python<'_>, alias: &str, texts: Vec<String>) -> PyResult<Vec<Vec<f32>>> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(core::xervo_embed_core(
                &self.inner,
                alias,
                texts,
            ))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Generate text using structured messages. Returns a GenerationResult.
    ///
    /// Each message may be a `Message` instance or a dict with `"role"` and `"content"` keys.
    #[pyo3(signature = (alias, messages, max_tokens=None, temperature=None, top_p=None))]
    fn generate(
        &self,
        py: Python,
        alias: &str,
        messages: Vec<Py<PyAny>>,
        max_tokens: Option<usize>,
        temperature: Option<f32>,
        top_p: Option<f32>,
    ) -> PyResult<crate::types::PyGenerationResult> {
        let msg_pairs = convert::extract_messages(py, messages)?;
        let result = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime().block_on(core::xervo_generate_core(
                    &self.inner,
                    alias,
                    msg_pairs,
                    max_tokens,
                    temperature,
                    top_p,
                ))
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        convert::generation_result_to_py(py, result)
    }

    /// Generate text from a single user prompt. Convenience wrapper around `generate()`.
    #[pyo3(signature = (alias, prompt, max_tokens=None, temperature=None, top_p=None))]
    fn generate_text(
        &self,
        py: Python,
        alias: &str,
        prompt: String,
        max_tokens: Option<usize>,
        temperature: Option<f32>,
        top_p: Option<f32>,
    ) -> PyResult<crate::types::PyGenerationResult> {
        let msg_pairs = vec![("user".to_string(), prompt)];
        let result = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime().block_on(core::xervo_generate_core(
                    &self.inner,
                    alias,
                    msg_pairs,
                    max_tokens,
                    temperature,
                    top_p,
                ))
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        convert::generation_result_to_py(py, result)
    }

    /// Extract facts from text with a kniv v7 model: the rows of
    /// ``uni.nlp.extract``.
    ///
    /// ``input`` is a string, a list of strings (one document each), or a list
    /// of ``{"speaker", "text"}`` dicts (one conversation). ``relations`` and
    /// ``entity_types`` are lists of names or ``{"name", "description"}``
    /// dicts; ``schema="graph"`` (or ``{"labels": [...], "edge_types": [...]}``)
    /// derives them from the declared schema instead.
    #[pyo3(signature = (input, *, alias=None, relations=None, entity_types=None, schema=None, top_per_pair=None, rel_offsets=None))]
    #[allow(clippy::too_many_arguments)]
    fn extract_facts(
        &self,
        py: Python<'_>,
        input: Py<PyAny>,
        alias: Option<String>,
        relations: Option<Py<PyAny>>,
        entity_types: Option<Py<PyAny>>,
        schema: Option<Py<PyAny>>,
        top_per_pair: Option<Py<PyAny>>,
        rel_offsets: Option<Py<PyAny>>,
    ) -> PyResult<Vec<crate::types::PyExtractedFact>> {
        let (input, options) = crate::convert::nlp_call_args(
            py,
            &input,
            alias,
            relations,
            entity_types,
            schema,
            top_per_pair,
            rel_offsets,
        )?;
        let rows = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime().block_on(core::xervo_extract_facts_core(
                    &self.inner,
                    input,
                    options,
                ))
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(rows
            .into_iter()
            .map(crate::convert::extracted_fact_to_py)
            .collect())
    }

    /// Extract typed entities from text with a kniv v7 model: the rows of
    /// ``uni.nlp.entities``. Arguments as for ``extract_facts``, without
    /// ``relations``, ``top_per_pair`` and ``rel_offsets``.
    #[pyo3(signature = (input, *, alias=None, entity_types=None, schema=None))]
    fn extract_entities(
        &self,
        py: Python<'_>,
        input: Py<PyAny>,
        alias: Option<String>,
        entity_types: Option<Py<PyAny>>,
        schema: Option<Py<PyAny>>,
    ) -> PyResult<Vec<crate::types::PyExtractedEntity>> {
        let (input, options) = crate::convert::nlp_call_args(
            py,
            &input,
            alias,
            None,
            entity_types,
            schema,
            None,
            None,
        )?;
        let rows = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime().block_on(
                    core::xervo_extract_entities_core(&self.inner, input, options),
                )
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(rows
            .into_iter()
            .map(crate::convert::extracted_entity_to_py)
            .collect())
    }

    /// Analyse text word by word with a kniv v7 model: the rows of
    /// ``uni.nlp.words``. ``input`` is as for ``extract_facts``.
    #[pyo3(signature = (input, *, alias=None))]
    fn analyze_words(
        &self,
        py: Python<'_>,
        input: Py<PyAny>,
        alias: Option<String>,
    ) -> PyResult<Vec<crate::types::PyAnalyzedWord>> {
        let (input, options) = crate::convert::nlp_analyze_args(py, &input, alias)?;
        let rows = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime().block_on(core::xervo_analyze_words_core(
                    &self.inner,
                    input,
                    options,
                ))
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(rows
            .into_iter()
            .map(crate::convert::analyzed_word_to_py)
            .collect())
    }

    /// Analyse text sentence by sentence with a kniv v7 model: the rows of
    /// ``uni.nlp.sentences``. ``input`` is as for ``extract_facts``.
    #[pyo3(signature = (input, *, alias=None))]
    fn analyze_sentences(
        &self,
        py: Python<'_>,
        input: Py<PyAny>,
        alias: Option<String>,
    ) -> PyResult<Vec<crate::types::PyAnalyzedSentence>> {
        let (input, options) = crate::convert::nlp_analyze_args(py, &input, alias)?;
        let rows = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime().block_on(
                    core::xervo_analyze_sentences_core(&self.inner, input, options),
                )
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        Ok(rows
            .into_iter()
            .map(crate::convert::analyzed_sentence_to_py)
            .collect())
    }

    /// Pre-load and cache specific model aliases so first inference is instant.
    fn prefetch(&self, py: Python<'_>, aliases: Vec<String>) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::xervo_prefetch_core(&self.inner, aliases))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Pre-load and cache every model in the Xervo catalog.
    fn prefetch_all(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::xervo_prefetch_all_core(&self.inner))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }
}

// ============================================================================
// Rule Registry (synchronous)
// ============================================================================

/// Facade for managing pre-compiled Locy rules.
///
/// Obtained via `db.rules()`, `session.rules()`, or `tx.rules()`.
#[pyclass(name = "RuleRegistry")]
pub struct PyRuleRegistry {
    pub(crate) registry: std::sync::Arc<std::sync::RwLock<uni_db::LocyRuleRegistry>>,
    /// Durable persister; `Some` only for the database-level registry, so
    /// session-, transaction-, and fork-scoped registries stay ephemeral.
    pub(crate) persister: Option<std::sync::Arc<uni_db::LocyRulePersister>>,
    /// The plugin registries rules are compiled against: the database's, or
    /// a session's and then the database's, as that scope's queries resolve
    /// plugins.
    pub(crate) plugins: Option<uni_db::query_crate::PluginContext>,
}

impl PyRuleRegistry {
    /// Builds the borrowed Rust facade, wiring the persister and plugin
    /// context when present.
    fn facade(&self) -> uni_db::RuleRegistry<'_> {
        let facade = match &self.persister {
            Some(persister) => uni_db::RuleRegistry::with_persister(&self.registry, persister),
            None => uni_db::RuleRegistry::new(&self.registry),
        };
        match &self.plugins {
            Some(plugins) => facade.with_plugin_context(plugins.clone()),
            None => facade,
        }
    }
}

#[pymethods]
impl PyRuleRegistry {
    /// Register Locy rules from a program string.
    fn register(&self, py: Python<'_>, program: &str) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(self.facade().register(program))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Remove a rule by name. Returns True if found and removed.
    fn remove(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(self.facade().remove(name)))
            .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// List names of all registered rules.
    fn list(&self) -> Vec<String> {
        self.facade().list()
    }

    /// Get metadata about a registered rule.
    fn get(&self, name: &str) -> Option<crate::types::PyRuleInfo> {
        self.facade()
            .get(name)
            .map(|info| crate::types::PyRuleInfo {
                name: info.name,
                clause_count: info.clause_count,
                is_recursive: info.is_recursive,
            })
    }

    /// Clear all registered rules.
    fn clear(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(self.facade().clear()))
            .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Get the number of registered rules.
    fn count(&self) -> usize {
        self.facade().count()
    }
}

// ============================================================================
// Compaction (synchronous)
// ============================================================================

/// Facade for compaction operations.
///
/// Obtained via `db.compaction()`.
#[pyclass(name = "Compaction")]
pub struct PyCompaction {
    inner: Arc<Uni>,
}

#[pymethods]
impl PyCompaction {
    /// Compact data for a label or edge type.
    fn compact(&self, py: Python<'_>, name: &str) -> PyResult<crate::types::PyCompactionStats> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::compact_core(&self.inner, name))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Wait for all background compaction to complete.
    fn wait(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::wait_for_compaction_core(&self.inner))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }
}

// ============================================================================
// Indexes (synchronous)
// ============================================================================

/// Facade for index management operations.
///
/// Obtained via `db.indexes()`.
#[pyclass(name = "Indexes")]
pub struct PyIndexes {
    inner: Arc<Uni>,
}

#[pymethods]
impl PyIndexes {
    /// List index definitions, optionally filtered by label.
    #[pyo3(signature = (label=None))]
    fn list(
        &self,
        py: Python,
        label: Option<&str>,
    ) -> PyResult<Vec<crate::types::IndexDefinitionInfo>> {
        let indexes = match label {
            Some(l) => core::list_indexes_core(&self.inner, l),
            None => core::list_all_indexes_core(&self.inner),
        };
        indexes
            .into_iter()
            .map(|i| convert::index_definition_to_py(py, i))
            .collect()
    }

    /// Rebuild indexes for a label. If background=true, returns a task ID.
    #[pyo3(signature = (label, background=false))]
    fn rebuild(&self, py: Python<'_>, label: &str, background: bool) -> PyResult<Option<String>> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(core::rebuild_indexes_core(
                &self.inner,
                label,
                background,
            ))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }

    /// Get status of all rebuild tasks.
    fn rebuild_status(&self, py: Python) -> PyResult<Vec<crate::types::IndexRebuildTaskInfo>> {
        let tasks = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime()
                    .block_on(core::index_rebuild_status_core(&self.inner))
            })
            .map_err(crate::exceptions::uni_error_to_pyerr)?;
        tasks
            .into_iter()
            .map(|t| convert::index_rebuild_task_to_py(py, t))
            .collect()
    }

    /// Retry failed rebuild tasks. Returns task IDs scheduled for retry.
    fn retry_failed(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(core::retry_index_rebuilds_core(&self.inner))
        })
        .map_err(crate::exceptions::uni_error_to_pyerr)
    }
}

// ============================================================================
// Params (synchronous)
// ============================================================================

/// Facade for session-scoped parameters.
///
/// Obtained via `session.params()`.
#[pyclass(name = "Params")]
pub struct PyParams {
    pub(crate) inner:
        std::sync::Arc<std::sync::RwLock<std::collections::HashMap<String, uni_db::Value>>>,
}

#[pymethods]
impl PyParams {
    /// Set a parameter.
    fn set(&self, py: Python, key: String, value: Py<PyAny>) -> PyResult<()> {
        let val = convert::py_object_to_value(py, &value)?;
        self.inner.write().unwrap().insert(key, val);
        Ok(())
    }

    /// Get a parameter value by key.
    fn get(&self, py: Python, key: &str) -> PyResult<Option<Py<PyAny>>> {
        let store = self.inner.read().unwrap();
        match store.get(key) {
            Some(v) => {
                let py_val = convert::value_to_py(py, v)?;
                Ok(Some(py_val))
            }
            None => Ok(None),
        }
    }

    /// Remove a parameter. Returns the previous value if it existed.
    fn unset(&self, py: Python, key: &str) -> PyResult<Option<Py<PyAny>>> {
        let mut store = self.inner.write().unwrap();
        match store.remove(key) {
            Some(v) => {
                let py_val = convert::value_to_py(py, &v)?;
                Ok(Some(py_val))
            }
            None => Ok(None),
        }
    }

    /// Get a snapshot of all parameters as a dict.
    fn get_all(&self, py: Python) -> PyResult<std::collections::HashMap<String, Py<PyAny>>> {
        let store = self.inner.read().unwrap();
        let mut result = std::collections::HashMap::new();
        for (k, v) in store.iter() {
            result.insert(k.clone(), convert::value_to_py(py, v)?);
        }
        Ok(result)
    }

    /// Set multiple parameters at once.
    fn set_all(
        &self,
        py: Python,
        params: std::collections::HashMap<String, Py<PyAny>>,
    ) -> PyResult<()> {
        let mut store = self.inner.write().unwrap();
        for (k, v) in params {
            let val = convert::py_object_to_value(py, &v)?;
            store.insert(k, val);
        }
        Ok(())
    }
}
