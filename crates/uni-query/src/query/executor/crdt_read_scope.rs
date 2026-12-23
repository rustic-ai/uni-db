// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The database's `crdt_decode_mode` over a query's execution.
//!
//! A stored CRDT is decoded where Arrow becomes a [`uni_common::Value`]
//! (`arrow_convert::arrow_to_value`, the UDF argument decoders), deep below
//! anything that holds the configuration. Rather than pass the mode through
//! every such helper, the executor installs it for the duration of each poll
//! of a query's plan ([`uni_crdt::with_read_mode`]): every operator and UDF a
//! poll runs on this thread reads it through [`uni_crdt::read_mode`].
//!
//! Work moved to another thread or task is outside the poll; it enters the
//! mode again through [`StatementScope`](crate::query::statement_scope). Outside
//! every scope a CRDT decodes `Strict`, the default, so one that fails
//! validation there is an error rather than a value the configuration may not
//! have asked for.

// Rust guideline compliant

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::Stream;
use uni_common::CrdtDecodeMode;

/// A future or stream whose every poll runs under one CRDT read mode.
pub(crate) struct ReadModeScoped<T> {
    inner: Pin<Box<T>>,
    mode: CrdtDecodeMode,
}

impl<T> ReadModeScoped<T> {
    /// Wraps `inner` so each poll sees `mode` as [`uni_crdt::read_mode`].
    pub(crate) fn new(inner: T, mode: CrdtDecodeMode) -> Self {
        Self {
            inner: Box::pin(inner),
            mode,
        }
    }
}

impl<T: Future> Future for ReadModeScoped<T> {
    type Output = T::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mode = self.mode;
        uni_crdt::with_read_mode(mode, || self.inner.as_mut().poll(cx))
    }
}

impl<T: Stream> Stream for ReadModeScoped<T> {
    type Item = T::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mode = self.mode;
        uni_crdt::with_read_mode(mode, || self.inner.as_mut().poll_next(cx))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    #[tokio::test]
    async fn every_poll_sees_the_mode_and_nothing_leaks_out() {
        let seen =
            ReadModeScoped::new(async { uni_crdt::read_mode() }, CrdtDecodeMode::Lenient).await;
        assert_eq!(seen, CrdtDecodeMode::Lenient);
        assert_eq!(uni_crdt::read_mode(), CrdtDecodeMode::Strict);

        let modes: Vec<CrdtDecodeMode> = ReadModeScoped::new(
            futures::stream::iter(0..3).map(|_| uni_crdt::read_mode()),
            CrdtDecodeMode::Lenient,
        )
        .collect()
        .await;
        assert_eq!(modes, vec![CrdtDecodeMode::Lenient; 3]);
        assert_eq!(uni_crdt::read_mode(), CrdtDecodeMode::Strict);
    }
}
