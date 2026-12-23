// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Streaming appender — row-by-row data loading for a single label.
//!
//! Wraps `BulkWriter` to provide an ergonomic, buffered append API for
//! loading large volumes of vertices into a single label.

use std::collections::HashMap;

use uni_common::{Result, UniError, Value};

use crate::bulk::{BulkBackend, BulkStats, BulkWriter, BulkWriterBuilder};

/// Builder for creating a [`StreamingAppender`].
pub struct AppenderBuilder {
    backend: BulkBackend,
    label: String,
    batch_size: usize,
    defer_vector_indexes: Option<bool>,
    defer_scalar_indexes: Option<bool>,
    max_buffer_size_bytes: Option<usize>,
    skip_before_triggers: bool,
}

impl AppenderBuilder {
    /// Create an appender builder for use within a Transaction.
    ///
    /// The Transaction already holds the session write guard, so the appender
    /// uses the unguarded bulk-writer path and does not acquire or release a
    /// guard of its own.
    pub fn new_from_tx(backend: BulkBackend, label: &str) -> Self {
        Self {
            backend,
            label: label.to_string(),
            batch_size: 5000,
            defer_vector_indexes: None,
            defer_scalar_indexes: None,
            max_buffer_size_bytes: None,
            skip_before_triggers: false,
        }
    }

    /// Set the number of rows to buffer before auto-flushing to the bulk writer.
    ///
    /// Default: 5000.
    pub fn batch_size(mut self, size: usize) -> Self {
        self.batch_size = size;
        self
    }

    /// Defer the label's vector indexes past `finish()`; see
    /// [`BulkWriterBuilder::defer_vector_indexes`].
    ///
    /// Default: unset, so they are rebuilt before `finish()` returns.
    pub fn defer_vector_indexes(mut self, defer: bool) -> Self {
        self.defer_vector_indexes = Some(defer);
        self
    }

    /// Defer the label's scalar (non-vector) indexes past `finish()`; see
    /// [`BulkWriterBuilder::defer_scalar_indexes`].
    ///
    /// Default: unset, so they are rebuilt before `finish()` returns.
    pub fn defer_scalar_indexes(mut self, defer: bool) -> Self {
        self.defer_scalar_indexes = Some(defer);
        self
    }

    /// Set the maximum buffer size in bytes before triggering a checkpoint.
    ///
    /// Default: 1 GB (from BulkWriter defaults).
    pub fn max_buffer_size_bytes(mut self, size: usize) -> Self {
        self.max_buffer_size_bytes = Some(size);
        self
    }

    /// Append even though a synchronous before-trigger subscribes to the
    /// label, without running it; see
    /// [`BulkWriterBuilder::skip_before_triggers`].
    ///
    /// Default: `false` (such a load is refused with
    /// `UniError::BulkLoadBlockedByTrigger`).
    pub fn skip_before_triggers(mut self, skip: bool) -> Self {
        self.skip_before_triggers = skip;
        self
    }

    /// Build the streaming appender.
    ///
    /// The owning Transaction already holds the session write guard, so the
    /// appender layers over an unguarded [`BulkWriter`].
    pub fn build(self) -> Result<StreamingAppender> {
        // Every field is named, so a new builder option fails to compile
        // until it is consumed here (`consumed-inputs` rule).
        let AppenderBuilder {
            backend,
            label,
            batch_size,
            defer_vector_indexes,
            defer_scalar_indexes,
            max_buffer_size_bytes,
            skip_before_triggers,
        } = self;
        let mut bulk_builder = BulkWriterBuilder::new_unguarded(backend)
            .batch_size(batch_size)
            .skip_before_triggers(skip_before_triggers);
        if let Some(defer) = defer_vector_indexes {
            bulk_builder = bulk_builder.defer_vector_indexes(defer);
        }
        if let Some(defer) = defer_scalar_indexes {
            bulk_builder = bulk_builder.defer_scalar_indexes(defer);
        }
        if let Some(max_buf) = max_buffer_size_bytes {
            bulk_builder = bulk_builder.max_buffer_size_bytes(max_buf);
        }
        let writer = bulk_builder.build()?;

        Ok(StreamingAppender {
            load_id: writer.load_id().to_string(),
            failed: None,
            writer: Some(writer),
            label,
            batch_size,
            buffer: Vec::with_capacity(batch_size),
        })
    }
}

/// A streaming appender for buffered, single-label data loading.
///
/// Rows are buffered internally and flushed to the underlying `BulkWriter`
/// when the buffer reaches `batch_size`. Call [`finish()`](Self::finish) to
/// flush remaining rows and commit.
///
/// The appender is always created from a Transaction, which owns the session
/// write guard for the appender's lifetime; the appender itself acquires no
/// guard.
pub struct StreamingAppender {
    writer: Option<BulkWriter>,
    label: String,
    batch_size: usize,
    buffer: Vec<HashMap<String, Value>>,
    /// The load's id, for errors after `writer` was given up.
    load_id: String,
    /// Why the load can no longer be finished: a flush failed, or was dropped,
    /// after it had taken the buffered rows.
    failed: Option<String>,
}

impl StreamingAppender {
    /// Append a single row of properties.
    ///
    /// The row is buffered internally. When the buffer reaches `batch_size`,
    /// it is automatically flushed to the underlying bulk writer, which puts
    /// each row in its declared form and fills its auto-embedded columns
    /// ([`BulkWriter::insert_vertices`]).
    ///
    /// # Errors
    ///
    /// As [`BulkWriter::insert_vertices`], for the buffer this append flushed.
    /// The error may be about any of its rows, and they are gone with it, so it
    /// ends the load: every later call, [`finish`](Self::finish) included,
    /// returns `UniError::BulkLoadFailed`, and nothing is stored.
    pub async fn append(&mut self, properties: impl Into<HashMap<String, Value>>) -> Result<()> {
        self.check_not_failed()?;
        self.buffer.push(properties.into());
        if self.buffer.len() >= self.batch_size {
            self.flush_buffer().await?;
        }
        Ok(())
    }

    /// Append an Arrow `RecordBatch` of rows.
    ///
    /// Each row in the batch is converted to a property map and buffered.
    /// Columns in the batch become property keys; values are converted from
    /// Arrow types to Uni [`Value`]s via `arrow_to_value`.
    ///
    /// # Errors
    ///
    /// As [`append`](Self::append). A batch that cannot be converted is refused
    /// whole, before any of its rows is buffered, and leaves the load as it was.
    pub async fn write_batch(&mut self, batch: &arrow_array::RecordBatch) -> Result<()> {
        self.check_not_failed()?;
        for props in crate::bulk::record_batch_to_property_maps(batch)? {
            self.buffer.push(props);
            if self.buffer.len() >= self.batch_size {
                self.flush_buffer().await?;
            }
        }
        Ok(())
    }

    /// Flush all buffered rows and commit the bulk writer.
    ///
    /// Consumes the appender. Returns statistics about the loading operation.
    ///
    /// # Errors
    ///
    /// As [`BulkWriter::commit`]: `UniError::BulkCommitIncomplete` and
    /// `UniError::BulkCommitOutcomeUnknown` keep their type -- they mean the
    /// load must not simply be retried -- and any other error means it was not
    /// applied. `UniError::BulkLoadFailed` names the failure of an earlier call.
    pub async fn finish(mut self) -> Result<BulkStats> {
        self.check_not_failed()?;
        self.flush_buffer().await?;
        let writer = self
            .writer
            .take()
            .ok_or_else(|| UniError::Internal(anyhow::anyhow!("Appender already finished")))?;
        let stats = writer.commit().await.map_err(typed_or_internal)?;
        Ok(stats)
    }

    /// Abort the appender without committing.
    ///
    /// Consumes the appender. Discards all buffered rows and rolls back any
    /// batches that were already flushed to storage, so no partially loaded
    /// rows survive the abort.
    ///
    /// # Errors
    ///
    /// Returns an error if the underlying bulk writer fails to roll back its
    /// flushed tables.
    pub async fn abort(mut self) -> Result<()> {
        self.buffer.clear();
        if let Some(writer) = self.writer.take() {
            // BulkWriter::abort rolls back / drops any flushed tables so that
            // previously flushed batches do not survive the abort.
            writer.abort().await.map_err(UniError::Internal)?;
        }
        Ok(())
    }

    /// Get the number of rows currently buffered (not yet flushed).
    pub fn buffered_count(&self) -> usize {
        self.buffer.len()
    }

    async fn flush_buffer(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let rows = std::mem::replace(&mut self.buffer, Vec::with_capacity(self.batch_size));
        // The rows leave the buffer here, and a failure does not say which of
        // them were good, so it ends the load. Marked for the duration: a
        // dropped future loses them too.
        self.failed = Some("a flush was dropped before it finished".to_string());
        let writer = self
            .writer
            .as_mut()
            .ok_or_else(|| UniError::Internal(anyhow::anyhow!("Appender already finished")))?;
        // Keep a typed rejection (e.g. a reserved property name) typed.
        match writer.insert_vertices(&self.label, rows).await {
            Ok(_) => {
                self.failed = None;
                Ok(())
            }
            Err(e) => {
                self.failed = Some(format!("{e:#}"));
                if let Some(writer) = self.writer.take()
                    && let Err(discard) = writer.abort().await
                {
                    tracing::warn!(
                        load_id = %self.load_id,
                        error = %discard,
                        "could not discard a failed load; version cleanup reclaims its files"
                    );
                }
                Err(typed_or_internal(e))
            }
        }
    }

    /// Refuse a call on a load that an earlier one ended.
    fn check_not_failed(&self) -> Result<()> {
        match &self.failed {
            None => Ok(()),
            Some(reason) => Err(UniError::BulkLoadFailed {
                load_id: self.load_id.clone(),
                reason: reason.clone(),
            }),
        }
    }
}

/// Keep a typed [`UniError`] carried in an `anyhow::Error` typed.
fn typed_or_internal(e: anyhow::Error) -> UniError {
    match e.downcast::<UniError>() {
        Ok(typed) => typed,
        Err(other) => UniError::Internal(other),
    }
}
