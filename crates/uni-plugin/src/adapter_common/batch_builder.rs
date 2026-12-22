//! Single-row [`RecordBatch`] / stream builders shared by loader adapters.
//!
//! `uni-plugin-rhai`'s procedure adapter materializes the plugin's
//! returned rows into one `RecordBatch` and then wraps it in a
//! `RecordBatchStreamAdapter` yielding exactly one item. The 1-batch
//! stream pattern is generic and unrelated to rhai. This module hosts
//! the shared implementation so future adapters (custom in-process
//! procedures, builtin synthetic catalogs) reuse it.
//!
//! These helpers are pure Arrow utilities; they do **not** depend on any
//! plugin-loader feature gate.

// Rust guideline compliant

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{ArrowError, SchemaRef};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::stream;

/// Construct a single-row [`RecordBatch`] from the supplied schema and
/// column arrays.
///
/// Thin wrapper over `RecordBatch::try_new` whose only purpose is to
/// give shared call sites a named function (so the rhai loader, future
/// synthetic catalogs, and tests share a vocabulary).
///
/// # Errors
///
/// Propagates [`ArrowError::SchemaError`] / [`ArrowError::InvalidArgumentError`]
/// when the supplied columns do not match the schema (column count, type
/// mismatch, or row-count mismatch).
pub fn single_row_record_batch(
    schema: SchemaRef,
    cols: Vec<ArrayRef>,
) -> Result<RecordBatch, ArrowError> {
    RecordBatch::try_new(schema, cols)
}

/// Construct a [`RecordBatch`] of `rows` rows from `schema` and `cols`,
/// zero columns included.
///
/// `RecordBatch::try_new` takes its row count from the first column, so it
/// refuses a batch without columns ("must either specify a row count or at
/// least one column"). A call with no arguments (`CALL p.zero()`,
/// `RETURN p.f()`) and a procedure that yields no columns build exactly that
/// batch; through `try_new` they failed before the plugin ran. Every adapter
/// that packs arguments or results into a batch builds it here.
///
/// # Errors
///
/// Propagates [`ArrowError::SchemaError`] / [`ArrowError::InvalidArgumentError`]
/// when the columns do not match the schema or do not have `rows` rows.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use arrow_schema::Schema;
/// use uni_plugin::adapter_common::batch_builder::record_batch_with_rows;
///
/// let batch = record_batch_with_rows(Arc::new(Schema::empty()), vec![], 3).unwrap();
/// assert_eq!((batch.num_columns(), batch.num_rows()), (0, 3));
/// ```
pub fn record_batch_with_rows(
    schema: SchemaRef,
    cols: Vec<ArrayRef>,
    rows: usize,
) -> Result<RecordBatch, ArrowError> {
    RecordBatch::try_new_with_options(
        schema,
        cols,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
}

/// Wrap a single [`RecordBatch`] in a one-item
/// [`SendableRecordBatchStream`].
///
/// Used by procedure adapters whose plugin produced exactly one batch
/// (and by tests that need a stream-shaped fixture for a one-row
/// constant input). The yielded schema is `Arc`-cloned from the
/// supplied `batch`.
#[must_use]
pub fn batch_into_stream(batch: RecordBatch) -> SendableRecordBatchStream {
    let schema = batch.schema();
    let stream = stream::iter(vec![Ok(batch)]);
    Box::pin(RecordBatchStreamAdapter::new(schema, stream))
}
