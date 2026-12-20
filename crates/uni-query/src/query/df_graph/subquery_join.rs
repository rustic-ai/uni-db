// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `SubqueryJoinExec`: a decorrelated subquery, joined to its outer rows.
//!
//! The physical form of `LogicalPlan::SubqueryJoin` (see
//! `crate::query::decorrelate`). The body was planned once with its
//! correlation removed; it returns, per row, the key values an outer row must
//! have to match it, and any value an output folds.
//!
//! Execution drains the body once into a hash table keyed on those values,
//! folding each key's rows as it goes (a count, or a list), then streams the
//! outer input and appends one column per output to every row, in input
//! order. An outer row with no matching body row gets the empty answer:
//! `false`, `0` or `[]`. So it is a semi- or anti-join when the column is
//! filtered on, and a left join plus a per-key aggregate otherwise, and the
//! outer rows keep their order and multiplicity either way.
//!
//! Keys compare as the planner guaranteed when it built the operator: both
//! sides of every key have one Arrow type, among those whose byte encoding
//! is Cypher equality (integers, strings, booleans). A NULL in any key part
//! matches nothing, as `=` with NULL is never true.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, Int64Builder, LargeBinaryBuilder};
use arrow_array::{ArrayRef, LargeListArray, RecordBatch};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties,
    SendableRecordBatchStream,
};
use futures::{StreamExt, TryStreamExt};
use uni_common::Value;
use uni_plugin::metered::OperatorMeter;

use crate::query::decorrelate::SubqueryAggregate;
use crate::query::df_graph::common::{arrow_err, compute_plan_properties, operator_reservation};
use crate::query::df_graph::unwind::arrow_to_json_value;

/// One appended column.
#[derive(Debug, Clone)]
pub(crate) struct JoinOutput {
    /// The appended column's name.
    pub(crate) column: String,
    /// How a key's body rows fold into the value.
    pub(crate) aggregate: SubqueryAggregate,
    /// Index of the folded body column, for the aggregates that read one.
    pub(crate) value: Option<usize>,
}

/// Whether `dt` is a key type whose row encoding compares as Cypher `=`.
///
/// Floats are left out on purpose: the row encoding tells `-0.0` from `0.0`
/// and matches `NaN` with itself, where Cypher equality does neither.
pub(crate) fn exact_key_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Boolean
    )
}

/// The item type of a `COLLECT {}` list: one CypherValue per element, as the
/// per-row path (`ExistsExecExpr`) builds it.
fn collect_item_field() -> Arc<Field> {
    Arc::new(Field::new("item", DataType::LargeBinary, true))
}

/// Joins outer rows to a decorrelated subquery body on equality keys.
#[derive(Debug)]
pub struct SubqueryJoinExec {
    input: Arc<dyn ExecutionPlan>,
    body: Arc<dyn ExecutionPlan>,
    outer_keys: Vec<Arc<dyn PhysicalExpr>>,
    body_keys: Vec<usize>,
    key_types: Vec<DataType>,
    outputs: Vec<JoinOutput>,
    form: &'static str,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl SubqueryJoinExec {
    /// Builds the operator. Both `input` and `body` must have one partition.
    ///
    /// # Errors
    ///
    /// When a key's two sides differ in type or the type is not an exact key
    /// type; the planner checks this first and declines instead.
    pub(crate) fn try_new(
        input: Arc<dyn ExecutionPlan>,
        body: Arc<dyn ExecutionPlan>,
        outer_keys: Vec<Arc<dyn PhysicalExpr>>,
        body_keys: Vec<usize>,
        outputs: Vec<JoinOutput>,
        form: &'static str,
    ) -> DFResult<Self> {
        let input_schema = input.schema();
        let body_schema = body.schema();
        let mut key_types = Vec::with_capacity(body_keys.len());
        for (outer, &b) in outer_keys.iter().zip(&body_keys) {
            let ot = outer.data_type(&input_schema)?;
            let bt = body_schema.field(b).data_type().clone();
            if ot != bt || !exact_key_type(&bt) {
                return Err(DataFusionError::Plan(format!(
                    "SubqueryJoinExec: key types differ or are inexact ({ot} vs {bt})"
                )));
            }
            key_types.push(bt);
        }
        let mut fields: Vec<Arc<Field>> = input_schema.fields().iter().cloned().collect();
        for out in &outputs {
            let dt = match out.aggregate {
                SubqueryAggregate::Exists => DataType::Boolean,
                SubqueryAggregate::CountRows | SubqueryAggregate::CountNonNull => DataType::Int64,
                SubqueryAggregate::Collect { .. } => DataType::LargeList(collect_item_field()),
            };
            fields.push(Arc::new(Field::new(&out.column, dt, true)));
        }
        let schema = Arc::new(Schema::new(fields));
        Ok(Self {
            properties: compute_plan_properties(Arc::clone(&schema)),
            input,
            body,
            outer_keys,
            body_keys,
            key_types,
            outputs,
            form,
            schema,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for SubqueryJoinExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let columns: Vec<&str> = self.outputs.iter().map(|o| o.column.as_str()).collect();
        write!(
            f,
            "SubqueryJoinExec: form={}, keys={}, outputs={columns:?}",
            self.form,
            self.body_keys.len()
        )
    }
}

impl ExecutionPlan for SubqueryJoinExec {
    fn name(&self) -> &str {
        "SubqueryJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input, &self.body]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let [input, body]: [Arc<dyn ExecutionPlan>; 2] = children
            .try_into()
            .map_err(|_| DataFusionError::Internal("SubqueryJoinExec needs two children".into()))?;
        Ok(Arc::new(Self::try_new(
            input,
            body,
            self.outer_keys.clone(),
            self.body_keys.clone(),
            self.outputs.clone(),
            self.form,
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        // The body is drained into the table and the outer input streamed
        // through it, both inside this operator's output polls: each goes
        // through the meter so its time is charged to the child, and the
        // build and probe work is this operator's own time.
        let meter = OperatorMeter::new(&self.metrics, partition);
        let body_stream = meter.input(self.body.execute(0, Arc::clone(&context))?);
        let input_stream = meter.input(self.input.execute(partition, Arc::clone(&context))?);
        let reservation = operator_reservation("SubqueryJoinExec", partition, &context);
        let probe = Arc::new(Probe {
            outer_keys: self.outer_keys.clone(),
            key_fields: self.key_types.iter().cloned().map(SortField::new).collect(),
            outputs: self.outputs.clone(),
            schema: Arc::clone(&self.schema),
        });
        let body_keys = self.body_keys.clone();
        let build_probe = Arc::clone(&probe);
        let stream = futures::stream::once(async move {
            let table = Table::build(body_stream, &body_keys, &build_probe, reservation).await?;
            let table = Arc::new(table);
            let rows = input_stream.map(move |batch| batch.and_then(|b| probe.probe(&table, &b)));
            Ok::<_, DataFusionError>(rows)
        })
        .try_flatten();
        Ok(meter.output(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        ))))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// What probing needs, shared by the build and the stream.
#[derive(Debug)]
struct Probe {
    outer_keys: Vec<Arc<dyn PhysicalExpr>>,
    key_fields: Vec<SortField>,
    outputs: Vec<JoinOutput>,
    schema: SchemaRef,
}

/// Per-key folded answers.
struct Table {
    groups: HashMap<Box<[u8]>, usize>,
    /// Per output, per group.
    counts: Vec<Vec<i64>>,
    lists: Vec<Vec<Vec<Value>>>,
    /// Holds the table's memory against the query's pool until it is dropped.
    _reservation: MemoryReservation,
}

impl Table {
    async fn build(
        mut body: SendableRecordBatchStream,
        body_keys: &[usize],
        probe: &Probe,
        reservation: MemoryReservation,
    ) -> DFResult<Self> {
        let converter = RowConverter::new(probe.key_fields.clone()).map_err(arrow_err)?;
        let n_out = probe.outputs.len();
        let mut table = Table {
            groups: HashMap::new(),
            counts: vec![Vec::new(); n_out],
            lists: vec![Vec::new(); n_out],
            _reservation: reservation.new_empty(),
        };
        while let Some(batch) = body.next().await {
            let batch = batch?;
            let keys: Vec<ArrayRef> = body_keys
                .iter()
                .map(|&i| Arc::clone(batch.column(i)))
                .collect();
            let rows = converter.convert_columns(&keys).map_err(arrow_err)?;
            let mut grown = 0usize;
            for row in 0..batch.num_rows() {
                if keys.iter().any(|k| k.is_null(row)) {
                    continue;
                }
                let bytes = rows.row(row);
                let next = table.groups.len();
                let group = match table.groups.get(bytes.as_ref()) {
                    Some(&g) => g,
                    None => {
                        let key: Box<[u8]> = bytes.as_ref().into();
                        grown += key.len() + std::mem::size_of::<usize>() * 2;
                        table.groups.insert(key, next);
                        for o in 0..n_out {
                            table.counts[o].push(0);
                            table.lists[o].push(Vec::new());
                        }
                        grown += n_out * (std::mem::size_of::<i64>() + 24);
                        next
                    }
                };
                for (o, out) in probe.outputs.iter().enumerate() {
                    let value = match out.value {
                        Some(c) => Some(arrow_to_json_value(batch.column(c), row)?),
                        None => None,
                    };
                    match out.aggregate {
                        SubqueryAggregate::Exists | SubqueryAggregate::CountRows => {
                            table.counts[o][group] += 1;
                        }
                        SubqueryAggregate::CountNonNull => {
                            if !matches!(value, Some(Value::Null) | None) {
                                table.counts[o][group] += 1;
                            }
                        }
                        SubqueryAggregate::Collect { skip_nulls } => {
                            let v = value.unwrap_or(Value::Null);
                            if !(skip_nulls && v == Value::Null) {
                                grown += 32;
                                table.lists[o][group].push(v);
                            }
                        }
                    }
                }
            }
            reservation.try_grow(grown)?;
        }
        table._reservation = reservation;
        Ok(table)
    }
}

impl Probe {
    fn probe(&self, table: &Table, batch: &RecordBatch) -> DFResult<RecordBatch> {
        let n = batch.num_rows();
        let keys: Vec<ArrayRef> = self
            .outer_keys
            .iter()
            .map(|k| k.evaluate(batch).and_then(|v| v.into_array(n)))
            .collect::<DFResult<_>>()?;
        let converter = RowConverter::new(self.key_fields.clone()).map_err(arrow_err)?;
        let rows = converter.convert_columns(&keys).map_err(arrow_err)?;
        let groups: Vec<Option<usize>> = (0..n)
            .map(|row| {
                if keys.iter().any(|k| k.is_null(row)) {
                    None
                } else {
                    table.groups.get(rows.row(row).as_ref()).copied()
                }
            })
            .collect();
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        for (o, out) in self.outputs.iter().enumerate() {
            let column: ArrayRef = match out.aggregate {
                SubqueryAggregate::Exists => {
                    let mut b = BooleanBuilder::with_capacity(n);
                    for g in &groups {
                        b.append_value(g.is_some_and(|g| table.counts[o][g] > 0));
                    }
                    Arc::new(b.finish())
                }
                SubqueryAggregate::CountRows | SubqueryAggregate::CountNonNull => {
                    let mut b = Int64Builder::with_capacity(n);
                    for g in &groups {
                        b.append_value(g.map_or(0, |g| table.counts[o][g]));
                    }
                    Arc::new(b.finish())
                }
                SubqueryAggregate::Collect { .. } => {
                    let mut values = LargeBinaryBuilder::new();
                    let mut offsets: Vec<i64> = Vec::with_capacity(n + 1);
                    offsets.push(0);
                    let mut total: i64 = 0;
                    for g in &groups {
                        if let Some(g) = g {
                            for v in &table.lists[o][*g] {
                                values.append_value(uni_common::cypher_value_codec::encode(v));
                                total += 1;
                            }
                        }
                        offsets.push(total);
                    }
                    Arc::new(LargeListArray::new(
                        collect_item_field(),
                        datafusion::arrow::buffer::OffsetBuffer::new(
                            datafusion::arrow::buffer::ScalarBuffer::from(offsets),
                        ),
                        Arc::new(values.finish()),
                        None,
                    ))
                }
            };
            columns.push(column);
        }
        RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(arrow_err)
    }
}
