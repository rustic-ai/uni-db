//! Aggregate adapter — bridges a CM `aggregate-plugin` instance to
//! [`AggregatePluginFn`] / [`PluginAccumulator`].
//!
//! Port of `uni_plugin_extism::adapter_aggregate`. Same envelope-less
//! state-passing shape — the CM ABI carries `state: list<u8>` as a
//! typed parameter rather than packing it into the IPC bytes, so the
//! envelope helper from the extism side is unnecessary here.

// Rust guideline compliant

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow_array::ArrayRef;
use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::scalar::ScalarValue;
use uni_plugin::QName;
use uni_plugin::adapter_common::arrow_types::argtype_to_arrow;
use uni_plugin::adapter_common::batch_builder::record_batch_with_rows;
use uni_plugin::errors::FnError;
use uni_plugin::limits::GuestLimits;
use uni_plugin::traits::aggregate::{AggSignature, AggregatePluginFn, PluginAccumulator};
use uni_plugin_wasm_rt::ipc::{decode_batch, encode_batch};

use crate::adapter_common::{call_guest, ipc_to_fn_err};
use crate::loader::AggregatePluginInstance;
use crate::pool::WasmInstancePool;

/// `AggregatePluginFn` adapter wrapping a CM aggregate-plugin pool.
pub struct ComponentAggregateFn {
    pool: Arc<WasmInstancePool<AggregatePluginInstance>>,
    limits: Arc<GuestLimits>,
    qname: QName,
    sig: AggSignature,
}

impl std::fmt::Debug for ComponentAggregateFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ComponentAggregateFn")
            .field("qname", &self.qname)
            .field("signature", &self.sig)
            .finish_non_exhaustive()
    }
}

impl ComponentAggregateFn {
    /// Construct a new adapter against the supplied pool.
    #[must_use]
    pub fn new(
        pool: Arc<WasmInstancePool<AggregatePluginInstance>>,
        limits: Arc<GuestLimits>,
        qname: QName,
        sig: AggSignature,
    ) -> Self {
        Self {
            pool,
            limits,
            qname,
            sig,
        }
    }

    fn call_new(&self) -> Result<Vec<u8>, FnError> {
        let qname_str = self.qname.to_string();
        call_guest(
            &self.pool,
            &self.limits,
            &format!("agg_new `{qname_str}`"),
            |instance| instance.agg_new(&qname_str),
        )
    }
}

impl AggregatePluginFn for ComponentAggregateFn {
    fn signature(&self) -> &AggSignature {
        &self.sig
    }

    fn create_accumulator(&self) -> Box<dyn PluginAccumulator> {
        let (state, init_err) = match self.call_new() {
            Ok(s) => (s, None),
            Err(e) => (Vec::new(), Some(e)),
        };
        Box::new(ComponentAggregateAccumulator {
            state,
            init_err,
            pool: Arc::clone(&self.pool),
            limits: Arc::clone(&self.limits),
            qname: self.qname.to_string(),
            args_schema: build_args_schema(&self.sig),
            returns_field: build_returns_field(&self.sig),
        })
    }
}

struct ComponentAggregateAccumulator {
    state: Vec<u8>,
    init_err: Option<FnError>,
    pool: Arc<WasmInstancePool<AggregatePluginInstance>>,
    limits: Arc<GuestLimits>,
    qname: String,
    args_schema: SchemaRef,
    returns_field: Field,
}

impl ComponentAggregateAccumulator {
    fn surface_init_err(&self) -> Result<(), FnError> {
        if let Some(e) = &self.init_err {
            // Cloned, so that the error it reports stays its cause.
            let mut err = e.clone();
            err.message = format!("aggregate init failed: {}", e.message);
            return Err(err);
        }
        Ok(())
    }
}

impl PluginAccumulator for ComponentAggregateAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), FnError> {
        let rows = values.first().map_or(0, |a| a.len());
        self.update_rows(values, rows)
    }

    fn update_rows(&mut self, values: &[ArrayRef], rows: usize) -> Result<(), FnError> {
        self.surface_init_err()?;
        // With an explicit row count: a zero-argument aggregate's batch has
        // no columns, and the guest counts its rows from the batch.
        let batch = record_batch_with_rows(Arc::clone(&self.args_schema), values.to_vec(), rows)
            .map_err(|e| {
                FnError::new(
                    FnError::CODE_TYPE_COERCION,
                    format!("update_batch RecordBatch: {e}"),
                )
            })?;
        let ipc = encode_batch(&batch).map_err(ipc_to_fn_err)?;
        let new_state = call_guest(
            &self.pool,
            &self.limits,
            &format!("agg_update `{}`", self.qname),
            |instance| instance.agg_update(&self.qname, &self.state, &ipc),
        )?;
        self.state = new_state;
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), FnError> {
        self.surface_init_err()?;
        if states.len() != 1 {
            return Err(FnError::new(
                FnError::CODE_TYPE_COERCION,
                format!(
                    "merge_batch expects 1 state column (opaque Binary); got {}",
                    states.len()
                ),
            ));
        }
        let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new(
            "partial_state",
            states[0].data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, states.to_vec()).map_err(|e| {
            FnError::new(
                FnError::CODE_TYPE_COERCION,
                format!("merge_batch RecordBatch: {e}"),
            )
        })?;
        let ipc = encode_batch(&batch).map_err(ipc_to_fn_err)?;
        let new_state = call_guest(
            &self.pool,
            &self.limits,
            &format!("agg_merge `{}`", self.qname),
            |instance| instance.agg_merge(&self.qname, &self.state, &ipc),
        )?;
        self.state = new_state;
        Ok(())
    }

    fn state(&self) -> Result<Vec<ScalarValue>, FnError> {
        self.surface_init_err()?;
        Ok(vec![ScalarValue::Binary(Some(self.state.clone()))])
    }

    fn evaluate(&self) -> Result<ScalarValue, FnError> {
        self.surface_init_err()?;
        let out_bytes = call_guest(
            &self.pool,
            &self.limits,
            &format!("agg_evaluate `{}`", self.qname),
            |instance| instance.agg_evaluate(&self.qname, &self.state),
        )?;
        let batch = decode_batch(&out_bytes)
            .map_err(ipc_to_fn_err)?
            .ok_or_else(|| {
                FnError::new(
                    FnError::CODE_UNEXPECTED_NULL,
                    format!("plugin agg_evaluate `{}` empty IPC", self.qname),
                )
            })?;
        if batch.num_columns() != 1 || batch.num_rows() != 1 {
            return Err(FnError::new(
                FnError::CODE_TYPE_COERCION,
                format!(
                    "plugin agg_evaluate `{}` must return 1×1; got {}×{}",
                    self.qname,
                    batch.num_rows(),
                    batch.num_columns()
                ),
            ));
        }
        if batch.column(0).data_type() != self.returns_field.data_type() {
            return Err(FnError::new(
                FnError::CODE_TYPE_COERCION,
                format!(
                    "plugin agg_evaluate `{}` returned {:?}, expected {:?}",
                    self.qname,
                    batch.column(0).data_type(),
                    self.returns_field.data_type()
                ),
            ));
        }
        ScalarValue::try_from_array(batch.column(0), 0).map_err(|e| {
            FnError::new(
                FnError::CODE_TYPE_COERCION,
                format!("agg_evaluate ScalarValue: {e}"),
            )
        })
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>() + self.state.capacity()
    }
}

fn build_args_schema(sig: &AggSignature) -> SchemaRef {
    let fields: Vec<Field> = sig
        .args
        .iter()
        .enumerate()
        .map(|(i, t)| Field::new(format!("arg{i}"), argtype_to_arrow(t), true))
        .collect();
    Arc::new(Schema::new(fields))
}

fn build_returns_field(sig: &AggSignature) -> Field {
    Field::new("returns", argtype_to_arrow(&sig.returns), true)
}
