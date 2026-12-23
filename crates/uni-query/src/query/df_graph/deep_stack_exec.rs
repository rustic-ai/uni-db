// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Stack space for a deep plan that DataFusion moves to another task.
//!
//! A statement with a deep plan runs under
//! [`deep_stack::run`](crate::query::deep_stack::run), but only on the thread
//! that polls it. `CoalescePartitionsExec` starts a task per input partition,
//! and each runs, polls and drops its part of the plan on a runtime thread with
//! an ordinary stack. This operator goes under it and does the same there.

// Rust guideline compliant

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, RecordBatchStream,
    SendableRecordBatchStream,
};
use futures::Stream;
use uni_plugin::metered::OperatorMeter;

use crate::query::deep_stack::{self, DropOnStack, OnStack};

/// Runs, polls and drops `input` with enough stack; otherwise a pass-through.
#[derive(Debug)]
pub(crate) struct DeepStackExec {
    input: DropOnStack<Arc<dyn ExecutionPlan>>,
    bytes: usize,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl DeepStackExec {
    /// Wraps `input` if the statement being planned needs extra stack.
    pub(crate) fn if_needed(input: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
        match deep_stack::needed() {
            0 => input,
            bytes => Arc::new(Self::new(input, bytes)),
        }
    }

    fn new(input: Arc<dyn ExecutionPlan>, bytes: usize) -> Self {
        // The child's own properties, unchanged: see `DeadlineGuardExec::new`.
        let properties = Arc::clone(input.properties());
        Self {
            input: DropOnStack::new(input, bytes),
            bytes,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for DeepStackExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "DeepStackExec")
    }
}

impl ExecutionPlan for DeepStackExec {
    fn name(&self) -> &str {
        "DeepStackExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let input = children
            .into_iter()
            .next()
            .ok_or_else(|| DataFusionError::Internal("DeepStackExec needs one child".into()))?;
        Ok(Arc::new(Self::new(input, self.bytes)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let meter = OperatorMeter::new(&self.metrics, partition);
        let input = deep_stack::run(self.bytes, || self.input.execute(partition, context))?;
        let stream = Box::pin(DeepStackStream {
            schema: input.schema(),
            input: OnStack::new(meter.input(input), self.bytes),
        });
        Ok(meter.output(stream))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct DeepStackStream {
    schema: SchemaRef,
    input: OnStack<SendableRecordBatchStream>,
}

impl Stream for DeepStackStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.input).poll_next(cx)
    }
}

impl RecordBatchStream for DeepStackStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
