// Rust guideline compliant
//! DataFusion adapter for [`uni_plugin::traits::aggregate::AggregatePluginFn`].
//!
//! Bridges plugin-registered aggregates (`AggregatePluginFn`) into the
//! DataFusion `AggregateUDFImpl` surface so the Cypher planner can
//! invoke `RETURN myAgg(x)` against any registry entry, not just the
//! handful of built-ins hard-coded in `df_planner.rs::translate_aggregates`.
//!
//! M9 ships this in support of `uni.plugin.declareAggregate` (see
//! `uni-plugin-custom::DeclaredAggregateFn`). The adapter is generic
//! across any `AggregatePluginFn` source — it does not assume the
//! declared shape.
//!
//! # State model
//!
//! Plugin aggregates' `AggSignature.state_fields` declares the schema
//! of partial state for distributed aggregation. The M9 declared
//! aggregates ship with `state_fields: vec![]` and
//! `supports_partial: false`; the adapter refuses to take or merge the state
//! of such an aggregate.
//!
//! # Zero-argument aggregates
//!
//! DataFusion hands an accumulator one array per argument and no row count,
//! so a zero-argument aggregate would see `&[]` for every batch and could not
//! count its group's rows. The planner calls such an aggregate with one
//! row-marker argument ([`PluginAggregateUdaf::call_args`]); the adapter
//! drops the marker and passes its length to
//! [`PluginAccumulator::update_rows`].

use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};

use arrow::array::ArrayRef;
use arrow::datatypes::Field;
use arrow_schema::DataType;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator as DfAccumulator, AggregateUDFImpl, Signature};
use datafusion::scalar::ScalarValue;
use uni_plugin::traits::aggregate::{AggSignature, AggregatePluginFn, PluginAccumulator};
use uni_plugin::traits::scalar::{ArgType, NullHandling};
use uni_plugin::{PluginRegistry, QName};

/// DataFusion `AggregateUDFImpl` wrapping a plugin-registered
/// aggregate looked up by [`QName`] in the shared [`PluginRegistry`].
///
/// Each accumulator call re-fetches the entry so hot-reload swaps land
/// for the next group; in-flight groups keep their accumulator.
pub struct PluginAggregateUdaf {
    qname: QName,
    name: String,
    registry: Arc<PluginRegistry>,
    sig: AggSignature,
    df_signature: Signature,
    /// Whether the aggregate takes no arguments, so DataFusion calls it with
    /// one row-marker column the adapter drops.
    row_marker: bool,
}

impl PluginAggregateUdaf {
    /// Construct an adapter over the named registry entry.
    ///
    /// `qname` and `sig` are captured at planner time; the actual
    /// `AggregatePluginFn` is fetched per-accumulator-construction from
    /// `registry` so reloads pick up.
    #[must_use]
    pub fn new(qname: QName, registry: Arc<PluginRegistry>, sig: AggSignature) -> Self {
        let row_marker = sig.args.is_empty();
        // `call_args` checks the number of arguments.
        let df_signature = Signature::variadic_any(sig.volatility);
        let name = format!("{}.{}", qname.namespace(), qname.local());
        Self {
            qname,
            name,
            registry,
            sig,
            df_signature,
            row_marker,
        }
    }

    /// The arguments DataFusion calls this aggregate with: `args`, or for a
    /// zero-argument aggregate one row-marker literal, so each batch the
    /// accumulator sees carries its row count.
    ///
    /// # Errors
    ///
    /// Refuses a number of arguments the aggregate does not declare
    /// ([`uni_plugin::call::check_type_count`]).
    pub fn call_args(
        &self,
        args: Vec<datafusion::logical_expr::Expr>,
    ) -> DFResult<Vec<datafusion::logical_expr::Expr>> {
        uni_plugin::call::check_type_count(&self.callee(), &self.sig.args, args.len())
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if self.row_marker {
            Ok(vec![datafusion::logical_expr::lit(true)])
        } else {
            Ok(args)
        }
    }

    fn callee(&self) -> uni_plugin::convert::Callee<'_> {
        uni_plugin::convert::Callee::new(uni_plugin::convert::CalleeKind::Aggregate, &self.name)
    }

    fn fetch(&self) -> DFResult<Arc<dyn AggregatePluginFn>> {
        self.registry
            .aggregate(&self.qname)
            .map(|e| Arc::clone(&e.aggregate))
            .ok_or_else(|| {
                DataFusionError::Execution(format!(
                    "PluginAggregateUdaf: registry entry for `{}` disappeared",
                    self.name
                ))
            })
    }
}

impl std::fmt::Debug for PluginAggregateUdaf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginAggregateUdaf")
            .field("qname", &self.qname)
            .field("supports_partial", &self.sig.supports_partial)
            .finish_non_exhaustive()
    }
}

impl PartialEq for PluginAggregateUdaf {
    fn eq(&self, other: &Self) -> bool {
        self.qname == other.qname
    }
}

impl Eq for PluginAggregateUdaf {}

impl Hash for PluginAggregateUdaf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl AggregateUDFImpl for PluginAggregateUdaf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.df_signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        // A zero-argument aggregate's one column is the row marker.
        if !self.row_marker {
            uni_plugin::convert::check_arg_types(&self.callee(), &self.sig.args, arg_types)?;
        }
        result_type_to_arrow(&self.sig.returns).ok_or_else(|| {
            DataFusionError::Execution(format!(
                "PluginAggregateUdaf `{}`: non-Arrow return type",
                self.name
            ))
        })
    }

    fn accumulator(&self, _args: AccumulatorArgs<'_>) -> DFResult<Box<dyn DfAccumulator>> {
        let agg = self.fetch()?;
        Ok(Box::new(PluginAccumulatorAdapter {
            inner: Mutex::new(agg.create_accumulator()),
            row_marker: self.row_marker,
            name: self.name.clone(),
            args: self.sig.args.clone(),
            returns: self.sig.returns.clone(),
            null_handling: self.sig.null_handling,
            supports_partial: self.sig.supports_partial,
        }))
    }

    fn state_fields(&self, _args: StateFieldsArgs<'_>) -> DFResult<Vec<Arc<Field>>> {
        Ok(self
            .sig
            .state_fields
            .iter()
            .map(|f| Arc::new(f.clone()))
            .collect())
    }
}

/// DataFusion `Accumulator` that forwards to a [`PluginAccumulator`].
///
/// DataFusion's [`DfAccumulator`] trait requires `Send + Sync`, while
/// the plugin trait only requires `Send`. The `Mutex` provides the
/// `Sync` upgrade without modifying the plugin ABI; under
/// DataFusion's `&mut self`-only call pattern the lock is uncontended
/// in practice.
struct PluginAccumulatorAdapter {
    inner: Mutex<Box<dyn PluginAccumulator>>,
    /// The first column is the row marker of a zero-argument aggregate.
    row_marker: bool,
    /// The aggregate's name, its declared argument types and its declared
    /// result type: arguments and the result cross the plugin boundary under
    /// [`uni_plugin::convert`].
    name: String,
    args: Vec<ArgType>,
    returns: ArgType,
    /// Whether rows with a `NULL` argument are shown to the accumulator.
    null_handling: NullHandling,
    /// Whether the accumulator has a partial state.
    supports_partial: bool,
}

impl std::fmt::Debug for PluginAccumulatorAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PluginAccumulatorAdapter")
            .finish_non_exhaustive()
    }
}

impl PluginAccumulatorAdapter {
    fn callee(&self) -> uni_plugin::convert::Callee<'_> {
        uni_plugin::convert::Callee::new(uni_plugin::convert::CalleeKind::Aggregate, &self.name)
    }

    /// Refuses to split an aggregate that declares no partial state: its
    /// `state()` holds nothing, so what one part folded would be lost.
    ///
    /// The planner aggregates in one phase, so only a spill asks for a state:
    /// the refusal is one of the memory limit, which the API reports as
    /// `UniError::MemoryLimitExceeded`.
    fn require_partial(&self) -> DFResult<()> {
        if self.supports_partial {
            return Ok(());
        }
        Err(DataFusionError::ResourcesExhausted(format!(
            "{} keeps no partial state (`supports_partial` is false), so its groups cannot be \
             spilled to disk; raise `max_query_memory` or make fewer groups",
            self.callee()
        )))
    }

    fn with_inner<F, R>(&self, f: F) -> DFResult<R>
    where
        F: FnOnce(&mut dyn PluginAccumulator) -> Result<R, uni_plugin::FnError>,
    {
        let mut guard = self
            .inner
            .lock()
            .map_err(|e| DataFusionError::Execution(format!("plugin accumulator lock: {e}")))?;
        f(guard.as_mut()).map_err(fn_err_to_df)
    }
}

impl DfAccumulator for PluginAccumulatorAdapter {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        let rows = values.first().map_or(0, |a| a.len());
        let values = if self.row_marker {
            values.get(1..).unwrap_or_default()
        } else {
            values
        };
        let values = uni_plugin::convert::convert_arg_arrays(values, &self.args, &self.callee())?;
        let (values, rows) =
            uni_plugin::call::skip_null_rows(&values, &self.args, self.null_handling, rows)?;
        if rows == 0 {
            return Ok(());
        }
        self.with_inner(|acc| acc.update_rows(&values, rows))
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        self.require_partial()?;
        self.with_inner(|acc| acc.merge_batch(states))
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        let value = self.with_inner(|acc| acc.evaluate())?;
        uni_plugin::convert::convert_result_scalar(value, &self.returns, &self.callee())
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        self.require_partial()?;
        self.with_inner(|acc| acc.state())
    }

    fn size(&self) -> usize {
        self.inner
            .lock()
            .map(|g| g.size())
            .unwrap_or(std::mem::size_of::<Self>())
    }
}

fn fn_err_to_df(e: uni_plugin::FnError) -> DataFusionError {
    crate::typed_error::df_error_with(format!("plugin aggregate: {e}"), e)
}

/// The Arrow type in which the engine carries a result declared `a`. Returns
/// `None` for non-Arrow shapes (`Variadic`).
fn result_type_to_arrow(a: &ArgType) -> Option<DataType> {
    match a {
        ArgType::Primitive(dt) => Some(uni_plugin::convert::engine_type(dt)),
        // `CypherValue` plugins ride through `LargeBinary` opaquely.
        ArgType::CypherValue => Some(DataType::LargeBinary),
        ArgType::Vector { len, element } => Some(DataType::FixedSizeList(
            Arc::new(Field::new("item", element.clone(), true)),
            i32::try_from(*len).ok()?,
        )),
        ArgType::Variadic(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Holds one value, as its state too.
    struct Held(i64);

    impl PluginAccumulator for Held {
        fn update_batch(&mut self, _values: &[ArrayRef]) -> Result<(), uni_plugin::FnError> {
            Ok(())
        }

        fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<(), uni_plugin::FnError> {
            self.0 += 1;
            Ok(())
        }

        fn state(&self) -> Result<Vec<ScalarValue>, uni_plugin::FnError> {
            Ok(vec![ScalarValue::Int64(Some(self.0))])
        }

        fn evaluate(&self) -> Result<ScalarValue, uni_plugin::FnError> {
            Ok(ScalarValue::Int64(Some(self.0)))
        }

        fn size(&self) -> usize {
            std::mem::size_of::<Self>()
        }
    }

    fn adapter(supports_partial: bool) -> PluginAccumulatorAdapter {
        PluginAccumulatorAdapter {
            inner: Mutex::new(Box::new(Held(7))),
            row_marker: false,
            name: "acme.held".to_owned(),
            args: vec![ArgType::Primitive(DataType::Int64)],
            returns: ArgType::Primitive(DataType::Int64),
            null_handling: NullHandling::PropagateNulls,
            supports_partial,
        }
    }

    #[test]
    fn an_aggregate_without_partial_state_is_never_split() {
        let mut whole = adapter(false);
        for refusal in [
            whole.state().expect_err("no state to give"),
            whole.merge_batch(&[]).expect_err("no state to merge"),
        ] {
            assert!(
                matches!(refusal, DataFusionError::ResourcesExhausted(_)),
                "{refusal:?}"
            );
            let message = refusal.to_string();
            assert!(message.contains("`acme.held`"), "{message}");
            assert!(message.contains("`max_query_memory`"), "{message}");
        }
        assert_eq!(whole.evaluate().unwrap(), ScalarValue::Int64(Some(7)));

        let mut parts = adapter(true);
        parts.merge_batch(&[]).unwrap();
        assert_eq!(parts.state().unwrap(), [ScalarValue::Int64(Some(8))]);
    }
}
