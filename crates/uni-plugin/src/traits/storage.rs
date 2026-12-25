//! Per-label plugin storage — `MATCH` / `CREATE` against a pluggable store.
//!
//! M5a (2026-05-24): the [`Storage`] trait is `#[async_trait]`. A plugin
//! registers a [`Storage`] instance for a native label via
//! [`crate::PluginRegistrar::label_storage`]; native-schema scans for that
//! label are routed through the plugin's store instead of the host backend.

use arrow_schema::SchemaRef;
use async_trait::async_trait;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;

use crate::errors::FnError;

/// Opaque write handle returned by [`Storage::write_batch`].
#[derive(Clone, Debug)]
pub struct WriteHandle {
    /// Backend-specific identifier (LSN, transaction id, …).
    pub id: u64,
}

/// Per-instance storage interface.
#[async_trait]
pub trait Storage: Send + Sync {
    /// Stream batches from `table` matching `predicate`.
    ///
    /// `predicate = None` means a full scan.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] if the read cannot start.
    async fn read_batch(
        &self,
        table: &str,
        predicate: Option<&Expr>,
    ) -> Result<SendableRecordBatchStream, FnError>;

    /// Write a single batch to `table`.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] on write failure.
    async fn write_batch(&self, table: &str, batch: &RecordBatch) -> Result<WriteHandle, FnError>;

    /// List tables known to this backend.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] if the listing cannot complete.
    async fn list_tables(&self) -> Result<Vec<String>, FnError>;

    /// Delete rows in `table` matching `predicate`. Returns the number of
    /// rows actually deleted.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] on delete failure.
    async fn delete(&self, table: &str, predicate: &Expr) -> Result<u64, FnError>;

    /// Whether this backend supports branched / forked state.
    fn supports_branching(&self) -> bool {
        false
    }

    /// Fork `src_branch` of `table` into `dst_branch`. Default: unsupported.
    ///
    /// Granularity is per-dataset (`table`) because real branching backends
    /// (Lance) track branches and versions independently per dataset.
    /// Multi-dataset orchestration (atomic across all tables of a logical
    /// fork) is the caller's responsibility.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] if branching is not supported or the fork
    /// operation fails (missing source branch, name collision, I/O).
    async fn fork(
        &self,
        _table: &str,
        _src_branch: &str,
        _dst_branch: &str,
    ) -> Result<(), FnError> {
        Err(FnError::new(
            0x10,
            "storage backend does not support branching",
        ))
    }

    /// Backend-declared schema for `table`, if known.
    async fn schema(&self, _table: &str) -> Option<SchemaRef> {
        None
    }
}
