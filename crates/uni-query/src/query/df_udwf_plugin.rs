// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! DataFusion adapter for plugin window functions.
//!
//! Bridges the [`WindowPluginFn`]
//! trait (bespoke `evaluate(partition, frame)` shape) onto DataFusion's
//! `WindowUDFImpl` + `PartitionEvaluator`, so a registered window plugin is
//! callable from a Cypher `... OVER (PARTITION BY ...)` clause. Mirrors the
//! aggregate adapter [`crate::query::df_udaf_plugin::PluginAggregateUdaf`].
//!
//! v1 evaluates over the **whole partition** (each row's frame spans the entire
//! partition); explicit `ROWS`/`RANGE` frame narrowing is not yet forwarded.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, FieldRef, Schema};
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion::logical_expr::{PartitionEvaluator, Signature, TypeSignature, WindowUDFImpl};
use uni_plugin::registry::WindowEntry;
use uni_plugin::traits::window::{WindowFrame, WindowPluginFn};

/// Map the plugin's declared return `ArgType` to a DataFusion `DataType`.
fn window_return_type(entry: &WindowEntry) -> DataType {
    use uni_plugin::traits::scalar::ArgType;
    match &entry.signature.returns {
        ArgType::Primitive(t) => uni_plugin::convert::engine_type(t),
        _ => DataType::LargeBinary,
    }
}

/// A registered [`WindowPluginFn`] exposed as a DataFusion `WindowUDF`.
pub(crate) struct PluginWindowUdwf {
    name: String,
    window: Arc<dyn WindowPluginFn>,
    signature: Signature,
    return_type: DataType,
    /// The declared argument and result types: values cross the plugin
    /// boundary under [`uni_plugin::convert`].
    declared: uni_plugin::traits::window::WindowSignature,
}

impl PluginWindowUdwf {
    pub(crate) fn new(name: String, entry: &WindowEntry) -> Self {
        Self {
            // `field` checks the arguments against the declaration.
            signature: Signature::one_of(
                vec![TypeSignature::Nullary, TypeSignature::VariadicAny],
                entry.signature.volatility,
            ),
            name,
            window: Arc::clone(&entry.window),
            return_type: window_return_type(entry),
            declared: entry.signature.clone(),
        }
    }

    fn callee(&self) -> uni_plugin::convert::Callee<'_> {
        uni_plugin::convert::Callee::new(uni_plugin::convert::CalleeKind::Window, &self.name)
    }
}

impl std::fmt::Debug for PluginWindowUdwf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginWindowUdwf")
            .field("name", &self.name)
            .finish()
    }
}

impl PartialEq for PluginWindowUdwf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && Arc::ptr_eq(&self.window, &other.window)
    }
}

impl Eq for PluginWindowUdwf {}

impl Hash for PluginWindowUdwf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl WindowUDFImpl for PluginWindowUdwf {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn partition_evaluator(
        &self,
        _args: PartitionEvaluatorArgs,
    ) -> DFResult<Box<dyn PartitionEvaluator>> {
        Ok(Box::new(PluginPartitionEvaluator {
            window: Arc::clone(&self.window),
            name: self.name.clone(),
            declared: self.declared.clone(),
        }))
    }
    fn field(&self, field_args: WindowUDFFieldArgs) -> DFResult<FieldRef> {
        // An argument type no value of which converts is refused at planning.
        let arg_types: Vec<DataType> = field_args
            .input_fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        uni_plugin::call::check_signature(&self.callee(), &self.declared.args, &arg_types)?;
        Ok(Arc::new(Field::new(
            field_args.name(),
            self.return_type.clone(),
            true,
        )))
    }
}

/// Per-partition evaluator that hands the whole partition to the plugin.
struct PluginPartitionEvaluator {
    window: Arc<dyn WindowPluginFn>,
    name: String,
    declared: uni_plugin::traits::window::WindowSignature,
}

impl std::fmt::Debug for PluginPartitionEvaluator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginPartitionEvaluator").finish()
    }
}

impl PartitionEvaluator for PluginPartitionEvaluator {
    fn evaluate_all(&mut self, values: &[ArrayRef], num_rows: usize) -> DFResult<ArrayRef> {
        let callee =
            uni_plugin::convert::Callee::new(uni_plugin::convert::CalleeKind::Window, &self.name);
        let values = uni_plugin::convert::convert_arg_arrays(values, &self.declared.args, &callee)?;
        // Reassemble the argument columns into a RecordBatch — the plugin's
        // partition view. Field names are positional (`arg0`, `arg1`, …).
        let fields: Vec<Field> = values
            .iter()
            .enumerate()
            .map(|(i, a)| Field::new(format!("arg{i}"), a.data_type().clone(), true))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let batch = RecordBatch::try_new(Arc::clone(&schema), values.clone()).map_err(|e| {
            crate::typed_error::df_error_with(format!("window partition batch: {e}"), e)
        })?;

        // v1: each row's frame is the entire partition.
        let frame = WindowFrame {
            schema,
            start: 0,
            end: num_rows,
            order_by_indices: Vec::new(),
            partition_by_indices: Vec::new(),
        };

        let out = self.window.evaluate(&batch, frame).map_err(|e| {
            crate::typed_error::df_error_with(format!("plugin window fn failed: {e}"), e)
        })?;
        match uni_plugin::convert::convert_result(
            datafusion::logical_expr::ColumnarValue::Array(out),
            &self.declared.returns,
            num_rows,
            &callee,
        )? {
            datafusion::logical_expr::ColumnarValue::Array(a) => Ok(a),
            datafusion::logical_expr::ColumnarValue::Scalar(s) => s.to_array_of_size(num_rows),
        }
    }
}
