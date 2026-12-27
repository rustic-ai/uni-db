// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Operator metrics that time only an operator's own work.
//!
//! `PROFILE` reports, per physical operator, the rows it produced and the
//! time it spent. DataFusion's [`BaselineMetrics`] holds both, but leaves the
//! timing to each operator, and a timer held across `poll_next` of the
//! operator's input charges the whole subtree below it to the operator: the
//! parent's time then contains its children's, and the times of a plan sum to
//! more than the query's wall time.
//!
//! [`OperatorMeter`] fixes that by construction. It measures each poll of the
//! operator's output stream and subtracts the time spent inside polls of the
//! operator's inputs, so `elapsed_compute` is the operator's **own** compute
//! time. It also records the output rows, so an operator that uses it always
//! reports a row count.
//!
//! # Contract
//!
//! For every custom `ExecutionPlan`:
//!
//! 1. `execute` builds one meter per partition with [`OperatorMeter::new`]
//!    from the operator's `ExecutionPlanMetricsSet`, and `metrics()` returns
//!    that set.
//! 2. Every stream obtained from a child (`child.execute(..)`) goes through
//!    [`OperatorMeter::input`] before the operator reads it. This includes a
//!    child executed lazily inside an async block.
//! 3. The stream `execute` returns is wrapped by [`OperatorMeter::output`].
//!    The operator itself neither starts a timer nor records output rows.
//! 4. Work the operator drives on another task (a spawned future whose result
//!    the output stream only receives) is wrapped by [`OperatorMeter::future`],
//!    so it is charged to the operator rather than lost.
//!
//! # How the subtraction works
//!
//! Each metered poll pushes a frame on a thread-local stack and, when it
//! returns, adds its own elapsed time to the frame below it. An input probe
//! is such a frame, so the output stream's frame learns how long its inputs
//! took within the same poll, on the same thread, and subtracts it. Polls on
//! another thread (an input drained by a spawned task) never meet the
//! operator's frame and are not subtracted, because they never ran inside
//! the operator's poll. Nested probes and outputs compose: a probe reports
//! only its own total, so a subtree is subtracted exactly once.

// Rust guideline compliant

use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::error::Result as DfResult;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet};
use futures::Stream;

thread_local! {
    /// Nanoseconds spent in nested metered polls, one entry per open frame.
    static FRAMES: RefCell<Vec<u128>> = const { RefCell::new(Vec::new()) };
}

/// Pops the frame it pushed even when the timed closure panics.
struct FrameGuard {
    start: Instant,
    finished: bool,
}

impl FrameGuard {
    fn enter() -> Self {
        FRAMES.with(|f| f.borrow_mut().push(0));
        Self {
            start: Instant::now(),
            finished: false,
        }
    }

    /// Closes the frame; returns `(total, nested)` and credits `total` to the
    /// enclosing frame.
    fn finish(mut self) -> (Duration, Duration) {
        self.finished = true;
        let total = self.start.elapsed();
        let nested = FRAMES.with(|f| {
            let mut frames = f.borrow_mut();
            let nested = frames.pop().unwrap_or(0);
            if let Some(parent) = frames.last_mut() {
                *parent += total.as_nanos();
            }
            nested
        });
        let nested = Duration::from_nanos(u64::try_from(nested).unwrap_or(u64::MAX));
        (total, nested)
    }
}

impl Drop for FrameGuard {
    fn drop(&mut self) {
        if !self.finished {
            FRAMES.with(|f| {
                let _ = f.borrow_mut().pop();
            });
        }
    }
}

/// Runs `poll` inside a frame; returns its result and the own time.
fn own_time<R>(poll: impl FnOnce() -> R) -> (R, Duration) {
    let guard = FrameGuard::enter();
    let out = poll();
    let (total, nested) = guard.finish();
    (out, total.saturating_sub(nested))
}

/// Per-partition metrics handle for one custom physical operator.
///
/// See the [module documentation](self) for the contract every operator
/// follows. Cloning is cheap; clones share the same counters.
#[derive(Debug, Clone)]
pub struct OperatorMeter {
    baseline: BaselineMetrics,
}

impl OperatorMeter {
    /// Registers the baseline metrics for `partition` in `metrics`.
    #[must_use]
    pub fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            baseline: BaselineMetrics::new(metrics, partition),
        }
    }

    /// Wraps a child's stream so the time spent polling it is not charged to
    /// this operator.
    #[must_use]
    pub fn input(&self, input: SendableRecordBatchStream) -> SendableRecordBatchStream {
        Box::pin(InputProbe { inner: input })
    }

    /// Wraps the operator's output stream: records output rows and the
    /// operator's own compute time.
    #[must_use]
    pub fn output(&self, stream: SendableRecordBatchStream) -> SendableRecordBatchStream {
        Box::pin(MeteredStream {
            inner: stream,
            baseline: self.baseline.clone(),
        })
    }

    /// Charges the polls of `fut` to this operator, for work driven on a task
    /// other than the one polling the output stream.
    ///
    /// Polls of metered inputs made inside `fut` are subtracted as usual.
    /// Output rows are not recorded here; the output stream records them.
    pub fn future<F: Future>(&self, fut: F) -> MeteredFuture<F> {
        MeteredFuture {
            inner: Box::pin(fut),
            baseline: self.baseline.clone(),
        }
    }

    /// The underlying metrics, for an operator that records extra values.
    ///
    /// Do not start a timer or record output rows on it: the meter does both.
    #[must_use]
    pub fn baseline(&self) -> &BaselineMetrics {
        &self.baseline
    }
}

/// The output side of an [`OperatorMeter`]: own-time and row accounting.
pub struct MeteredStream {
    inner: SendableRecordBatchStream,
    baseline: BaselineMetrics,
}

impl fmt::Debug for MeteredStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MeteredStream").finish_non_exhaustive()
    }
}

impl Stream for MeteredStream {
    type Item = DfResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let (poll, own) = own_time(|| self.inner.as_mut().poll_next(cx));
        self.baseline.elapsed_compute().add_duration(own);
        self.baseline.record_poll(poll)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl RecordBatchStream for MeteredStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

/// The input side of an [`OperatorMeter`]: marks time spent in a child.
struct InputProbe {
    inner: SendableRecordBatchStream,
}

impl Stream for InputProbe {
    type Item = DfResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // The frame's total is credited to the enclosing (operator) frame by
        // `finish`; the probe itself records nothing.
        own_time(|| self.inner.as_mut().poll_next(cx)).0
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl RecordBatchStream for InputProbe {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

/// A future whose polls are charged to an operator; see
/// [`OperatorMeter::future`].
pub struct MeteredFuture<F> {
    inner: Pin<Box<F>>,
    baseline: BaselineMetrics,
}

impl<F> fmt::Debug for MeteredFuture<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MeteredFuture").finish_non_exhaustive()
    }
}

impl<F: Future> Future for MeteredFuture<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let (poll, own) = own_time(|| self.inner.as_mut().poll(cx));
        self.baseline.elapsed_compute().add_duration(own);
        poll
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use futures::StreamExt;

    use super::*;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]))
    }

    fn batch(n: i64) -> RecordBatch {
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from_iter_values(0..n))])
            .expect("batch")
    }

    /// A stream that busy-waits `work` before yielding each batch.
    fn slow(batches: usize, work: Duration) -> SendableRecordBatchStream {
        let s = futures::stream::iter(0..batches).map(move |_| {
            let t = Instant::now();
            while t.elapsed() < work {
                std::hint::spin_loop();
            }
            Ok(batch(4))
        });
        Box::pin(RecordBatchStreamAdapter::new(schema(), s))
    }

    fn elapsed_ms(set: &ExecutionPlanMetricsSet) -> f64 {
        set.clone_inner().elapsed_compute().unwrap_or(0) as f64 / 1e6
    }

    /// A pass-through parent whose child spins 20 ms must not report the
    /// child's time as its own, and must count the rows it passed.
    #[tokio::test]
    async fn parent_time_excludes_metered_input() {
        let child_set = ExecutionPlanMetricsSet::new();
        let child = OperatorMeter::new(&child_set, 0);
        let child_out = child.output(slow(4, Duration::from_millis(5)));

        let parent_set = ExecutionPlanMetricsSet::new();
        let parent = OperatorMeter::new(&parent_set, 0);
        let mut out = parent.output(parent.input(child_out));
        let mut rows = 0;
        while let Some(b) = out.next().await {
            rows += b.expect("batch").num_rows();
        }
        assert_eq!(rows, 16);
        assert_eq!(parent_set.clone_inner().output_rows(), Some(16));
        assert_eq!(child_set.clone_inner().output_rows(), Some(16));
        let (parent_ms, child_ms) = (elapsed_ms(&parent_set), elapsed_ms(&child_set));
        assert!(child_ms >= 19.0, "child did the work: {child_ms} ms");
        assert!(
            parent_ms < 5.0,
            "parent charged with its child's work: {parent_ms} ms (child {child_ms} ms)"
        );
    }

    /// Unmetered work between two metered operators (a DataFusion operator)
    /// is subtracted from the parent too: the probe covers the whole subtree.
    #[tokio::test]
    async fn probe_covers_unmetered_subtree() {
        let parent_set = ExecutionPlanMetricsSet::new();
        let parent = OperatorMeter::new(&parent_set, 0);
        let mut out = parent.output(parent.input(slow(2, Duration::from_millis(10))));
        while out.next().await.is_some() {}
        assert!(elapsed_ms(&parent_set) < 5.0, "{}", elapsed_ms(&parent_set));
    }

    /// Without a probe, the input's time is the operator's: the meter only
    /// subtracts what it was told is a child.
    #[tokio::test]
    async fn own_work_is_charged() {
        let set = ExecutionPlanMetricsSet::new();
        let meter = OperatorMeter::new(&set, 0);
        let mut out = meter.output(slow(2, Duration::from_millis(10)));
        while out.next().await.is_some() {}
        assert!(elapsed_ms(&set) >= 19.0, "{}", elapsed_ms(&set));
    }

    /// A future driven elsewhere is charged through `future`, minus its
    /// metered inputs.
    #[tokio::test]
    async fn metered_future_subtracts_inputs() {
        let set = ExecutionPlanMetricsSet::new();
        let meter = OperatorMeter::new(&set, 0);
        let input = meter.input(slow(2, Duration::from_millis(10)));
        let fut = meter.future(async move {
            let n = input.count().await;
            let t = Instant::now();
            while t.elapsed() < Duration::from_millis(10) {
                std::hint::spin_loop();
            }
            n
        });
        assert_eq!(tokio::spawn(fut).await.expect("join"), 2);
        let ms = elapsed_ms(&set);
        assert!(
            (9.0..19.0).contains(&ms),
            "own 10 ms, input 20 ms: got {ms}"
        );
    }

    /// A panic inside a metered poll leaves the frame stack balanced.
    #[test]
    fn frames_balance_after_panic() {
        let r = std::panic::catch_unwind(|| own_time(|| panic!("boom")));
        assert!(r.is_err());
        assert_eq!(FRAMES.with(|f| f.borrow().len()), 0);
    }
}
