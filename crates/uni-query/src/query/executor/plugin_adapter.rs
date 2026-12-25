// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Adapter bridging legacy `CustomScalarFn` closures to `uni-plugin`'s
//! `ScalarPluginFn` trait.
//!
//! M2's facade keeps the public `CustomFunctionRegistry::register` API
//! intact while routing registrations into a shadow `PluginRegistry`. This
//! adapter is the bridge: it wraps a `Fn(&[Value]) -> Result<Value>`
//! closure into a type implementing `ScalarPluginFn` so it can live in the
//! plugin registry.
//!
//! As subsequent M2 commits migrate built-ins to native Arrow signatures
//! (`ArgType::Primitive`), this row-per-call adapter remains as the slow
//! path for legacy registrations declaring `ArgType::CypherValue`.

use std::sync::OnceLock;

use arrow_array::Array;
use arrow_schema::DataType;
use datafusion::logical_expr::{ColumnarValue, Volatility};
use uni_common::Value;
use uni_plugin::FnError;
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};

use uni_query_functions::custom_functions::CustomScalarFn;
use uni_store::storage::arrow_convert;

/// `ScalarPluginFn` impl that wraps a legacy `Fn(&[Value]) -> Result<Value>`
/// closure.
///
/// Used by `CustomFunctionRegistry` to populate its shadow `PluginRegistry`.
/// Iterates rows, converts each row's columns to `Value`s, invokes the
/// closure, and collects results into a `LargeBinary` column (the legacy
/// CypherValue transport).
///
/// This is the *slow path* — primitive-typed UDFs will go through a
/// `NativeArrowUdf` (M2 follow-up) that skips the per-row `Value`
/// round-trip entirely.
pub struct ValueRowFn {
    name: String,
    signature: OnceLock<FnSignature>,
    inner: CustomScalarFn,
}

impl ValueRowFn {
    /// Wrap a legacy closure into a plugin-compatible scalar function.
    #[must_use]
    pub fn new(name: impl Into<String>, inner: CustomScalarFn) -> Self {
        Self {
            name: name.into(),
            signature: OnceLock::new(),
            inner,
        }
    }
}

impl std::fmt::Debug for ValueRowFn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValueRowFn")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl ScalarPluginFn for ValueRowFn {
    fn signature(&self) -> &FnSignature {
        // The legacy registry has no signature metadata; we synthesize a
        // generic `CypherValue → CypherValue` signature that goes through
        // the LargeBinary transport on the DataFusion side.
        self.signature.get_or_init(|| FnSignature {
            // Variadic CypherValue input (the legacy closure shape never
            // declared arities).
            args: vec![ArgType::Variadic(Box::new(ArgType::CypherValue))],
            returns: ArgType::CypherValue,
            volatility: Volatility::Volatile,
            null_handling: NullHandling::UserHandled,
        })
    }

    fn invoke(&self, args: &[ColumnarValue], rows: usize) -> Result<ColumnarValue, FnError> {
        // Materialize each ColumnarValue into a row-major Vec<Vec<Value>>.
        let materialized: Vec<Vec<Value>> = args
            .iter()
            .map(|c| columnar_to_values(c, rows))
            .collect::<Result<Vec<_>, _>>()?;

        let mut out_values: Vec<Value> = Vec::with_capacity(rows);
        for row in 0..rows {
            let mut row_args: Vec<Value> = Vec::with_capacity(materialized.len());
            for col in &materialized {
                row_args.push(col[row].clone());
            }
            let v = (self.inner)(&row_args).map_err(|e| {
                FnError::new(
                    0x1000,
                    format!("legacy scalar fn `{}` failed: {e}", self.name),
                )
            })?;
            out_values.push(v);
        }

        // Serialize as LargeBinary (the legacy CypherValue transport).
        values_to_large_binary(&out_values)
    }
}

/// Convert a [`ColumnarValue`] to a `Vec<Value>` of length `rows`.
///
/// A cell that does not decode is an error: read as null it told the function
/// that a value it could not be given was absent.
fn columnar_to_values(c: &ColumnarValue, rows: usize) -> Result<Vec<Value>, FnError> {
    let value = |array: &dyn Array, row: usize| {
        arrow_convert::arrow_to_value(array, row, None).map_err(|e| {
            FnError::new(
                FnError::CODE_TYPE_COERCION,
                format!(
                    "custom function argument of type {}: {e}",
                    array.data_type()
                ),
            )
        })
    };
    match c {
        ColumnarValue::Scalar(s) => {
            let one = s
                .to_array()
                .map_err(|e| FnError::new(FnError::CODE_TYPE_COERCION, e.to_string()))?;
            Ok(vec![value(one.as_ref(), 0)?; rows])
        }
        ColumnarValue::Array(arr) => (0..arr.len()).map(|i| value(arr.as_ref(), i)).collect(),
    }
}

/// The results as encoded values, which is what the function's signature says.
fn values_to_large_binary(values: &[Value]) -> Result<ColumnarValue, FnError> {
    let column = arrow_convert::values_to_array(values, &DataType::LargeBinary)
        .map_err(|e| FnError::new(FnError::CODE_TYPE_COERCION, e.to_string()))?;
    Ok(ColumnarValue::Array(column))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, LargeBinaryArray};

    use super::*;
    use uni_common::Value;

    #[test]
    fn value_row_fn_invokes_closure_for_each_row() {
        let closure: CustomScalarFn = Arc::new(|args: &[Value]| {
            // double the first int
            match args.first() {
                Some(Value::Int(i)) => Ok(Value::Int(i * 2)),
                _ => Ok(Value::Null),
            }
        });
        let f = ValueRowFn::new("double", closure);
        let input =
            ColumnarValue::Array(Arc::new(Int64Array::from(vec![1_i64, 2, 3])) as Arc<dyn Array>);
        let out = f.invoke(&[input], 3).expect("invoke");
        // Output is LargeBinary; decode each value.
        let arr = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array output"),
        };
        let lb = arr
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("LargeBinaryArray");
        let vs: Vec<Value> = (0..lb.len())
            .map(|i| arrow_convert::arrow_to_value(lb, i, None).unwrap())
            .collect();
        assert_eq!(vs, vec![Value::Int(2), Value::Int(4), Value::Int(6)]);
    }

    #[test]
    fn value_row_fn_handles_nulls() {
        let closure: CustomScalarFn =
            Arc::new(|args: &[Value]| Ok(args.first().cloned().unwrap_or(Value::Null)));
        let f = ValueRowFn::new("identity", closure);
        let input = ColumnarValue::Array(
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as Arc<dyn Array>
        );
        let out = f.invoke(&[input], 3).expect("invoke");
        let arr = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!(),
        };
        let lb = arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        assert!(!lb.is_null(0));
        assert!(lb.is_null(1));
        assert!(!lb.is_null(2));
    }
}
