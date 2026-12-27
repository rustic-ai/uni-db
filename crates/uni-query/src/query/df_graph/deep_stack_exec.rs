// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a plan runs under, for the part DataFusion moves to another task.
//!
//! A statement runs under its [`StatementScope`], but only on the thread that
//! polls it. `CoalescePartitionsExec` starts a task per input partition, and
//! each runs, polls and drops its part of the plan on a runtime thread, with an
//! ordinary stack, the default CRDT read mode and no statement limits. This
//! operator goes under it and enters the statement's scope there. `EXPLAIN`
//! names it `DeepStackExec` where that includes a larger stack, which only a
//! deep statement has, and `StatementScopeExec` elsewhere.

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

use super::GraphExecutionContext;
use crate::query::deep_stack::DropOnStack;
use crate::query::statement_scope::StatementScope;

/// Runs, polls and drops `input` in the statement's scope; otherwise a
/// pass-through.
#[derive(Debug)]
pub(crate) struct DeepStackExec {
    input: DropOnStack<Arc<dyn ExecutionPlan>>,
    scope: StatementScope,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl DeepStackExec {
    /// Wraps `input` if a task of its own would run it differently: the
    /// statement needs extra stack, a CRDT read mode that is not the default, or
    /// has limits its evaluators must keep.
    ///
    /// The operators that need the plugin context carry it themselves.
    pub(crate) fn if_needed(
        input: Arc<dyn ExecutionPlan>,
        graph_ctx: &GraphExecutionContext,
    ) -> Arc<dyn ExecutionPlan> {
        let scope = StatementScope::of(graph_ctx);
        if scope.is_default() {
            input
        } else {
            Arc::new(Self::new(input, scope))
        }
    }

    fn new(input: Arc<dyn ExecutionPlan>, scope: StatementScope) -> Self {
        // The child's own properties, unchanged: see `DeadlineGuardExec::new`.
        let properties = Arc::clone(input.properties());
        Self {
            input: DropOnStack::new(input, scope.stack()),
            scope,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for DeepStackExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for DeepStackExec {
    fn name(&self) -> &str {
        if self.scope.stack() > 0 {
            "DeepStackExec"
        } else {
            "StatementScopeExec"
        }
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
        Ok(Arc::new(Self::new(input, self.scope.clone())))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let meter = OperatorMeter::new(&self.metrics, partition);
        let input = self
            .scope
            .enter(|| self.input.execute(partition, context))?;
        let stream = Box::pin(DeepStackStream {
            schema: input.schema(),
            input: DropOnStack::new(meter.input(input), self.scope.stack()),
            scope: self.scope.clone(),
        });
        Ok(meter.output(stream))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct DeepStackStream {
    schema: SchemaRef,
    input: DropOnStack<SendableRecordBatchStream>,
    scope: StatementScope,
}

impl Stream for DeepStackStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        this.scope.enter(|| this.input.as_mut().poll_next(cx))
    }
}

impl RecordBatchStream for DeepStackStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}
