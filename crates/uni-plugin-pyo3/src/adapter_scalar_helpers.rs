//! Shared helpers used by the scalar / aggregate / procedure adapters
//! for marshaling per-row values between Arrow arrays and Python objects.

#![cfg(feature = "pyo3")]

use std::sync::Arc;

use arrow_array::builder::{BooleanBuilder, Float64Builder, Int64Builder, StringBuilder};
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow_schema::DataType;
use datafusion::logical_expr::Volatility;
use datafusion::scalar::ScalarValue;
use pyo3::IntoPyObjectExt;
use pyo3::prelude::*;
use pyo3::types::{PyAnyMethods, PyTracebackMethods};

use uni_plugin::errors::FnError;

/// Map a manifest type-name spelling to the v1 primitive [`DataType`].
///
/// Recognizes the float/int/string/bool families (case-insensitive,
/// trimmed). Returns `None` for unknown names so each caller can wrap
/// the failure in its own error type with a tailored message.
#[must_use]
pub fn type_name_to_datatype(name: &str) -> Option<DataType> {
    match name.trim().to_ascii_lowercase().as_str() {
        "float" | "float64" | "double" => Some(DataType::Float64),
        "int" | "int64" | "long" => Some(DataType::Int64),
        "string" | "str" | "utf8" => Some(DataType::Utf8),
        "bool" | "boolean" => Some(DataType::Boolean),
        _ => None,
    }
}

/// Map a determinism declaration to a DataFusion volatility.
///
/// # Errors
///
/// Returns an [`FnError`] for a name that is none of
/// [`volatility_from_determinism`](uni_plugin::adapter_common::volatility_from_determinism)'s.
pub fn determinism_to_volatility(determinism: &str) -> Result<Volatility, FnError> {
    uni_plugin::adapter_common::volatility_from_determinism(determinism).ok_or_else(|| {
        FnError::new(
            0x80,
            format!(
                "unknown determinism `{determinism}`; expected pure, session or nondeterministic"
            ),
        )
    })
}

/// Read scalar at `row` from `arr` and produce a `Bound<PyAny>`.
///
/// # Errors
///
/// Returns [`FnError`] when the Arrow array kind doesn't match `dt`
/// or `dt` is outside the v1 supported set (Float64/Int64/Utf8/Boolean).
pub fn scalar_to_py<'py>(
    py: Python<'py>,
    arr: &dyn Array,
    row: usize,
    dt: &DataType,
) -> Result<Bound<'py, PyAny>, FnError> {
    /// One match arm per primitive: downcast, read the row, convert to Python.
    macro_rules! arm {
        ($variant:ident, $arr_ty:ty, $label:literal) => {{
            let a = arr
                .as_any()
                .downcast_ref::<$arr_ty>()
                .ok_or_else(|| FnError::new(0x83, concat!("expected ", stringify!($arr_ty))))?;
            a.value(row)
                .into_bound_py_any(py)
                .map_err(|e| FnError::new(0x83, format!(concat!($label, "→py: {}"), e)))
        }};
    }
    match dt {
        DataType::Float64 => arm!(Float64, Float64Array, "f64"),
        DataType::Int64 => arm!(Int64, Int64Array, "i64"),
        DataType::Utf8 => arm!(Utf8, StringArray, "utf8"),
        DataType::Boolean => arm!(Boolean, BooleanArray, "bool"),
        other => Err(FnError::new(
            0x83,
            format!(
                "PyO3 row helper: input type `{other}` not yet supported \
             (v1 covers Float64/Int64/Utf8/Boolean)"
            ),
        )),
    }
}

/// The Arrow scalar a Python `bool`, `int`, `float` or `str` is, by its own
/// type; `None` for any other object.
///
/// `bool` is tested before `int` (it is a subclass), so `True` is a boolean
/// and is not read as 1.
///
/// # Errors
///
/// Returns [`FnError`] for an `int` outside the `i64` range.
fn py_natural_scalar(obj: &Bound<'_, PyAny>) -> Result<Option<ScalarValue>, FnError> {
    use pyo3::types::{PyBool, PyFloat, PyInt, PyString};
    let bad = |e: PyErr| FnError::new(0x83, format!("py value: {e}"));
    Ok(Some(if obj.is_instance_of::<PyBool>() {
        ScalarValue::Boolean(Some(obj.extract().map_err(bad)?))
    } else if obj.is_instance_of::<PyInt>() {
        ScalarValue::Int64(Some(obj.extract().map_err(bad)?))
    } else if obj.is_instance_of::<PyFloat>() {
        ScalarValue::Float64(Some(obj.extract().map_err(bad)?))
    } else if obj.is_instance_of::<PyString>() {
        ScalarValue::Utf8(Some(obj.extract().map_err(bad)?))
    } else {
        return Ok(None);
    }))
}

/// Convert a value a Python function returned into a [`ScalarValue`] of its
/// declared type `dt`, under the plugin-boundary contract
/// ([`uni_plugin::convert`]).
///
/// A Python `bool`, `int`, `float` or `str` converts exactly or is a
/// `TypeError` naming `qname` and the slot: an `int` above 2^53 where a float
/// is declared is not rounded, a fractional `float` where an integer is
/// declared is refused, a `bool` is never read as 0 or 1. Another object (a
/// NumPy scalar, say) is extracted as the declared type, which it must
/// support.
///
/// # Errors
///
/// Returns [`FnError`] when the value does not convert to `dt`.
pub fn py_to_declared(
    obj: &Bound<'_, PyAny>,
    dt: &DataType,
    callee: &uni_plugin::convert::Callee<'_>,
    slot: uni_plugin::convert::Slot<'_>,
) -> Result<ScalarValue, FnError> {
    if obj.is_none() {
        return ScalarValue::try_from(dt).map_err(|e| FnError::new(0x83, e.to_string()));
    }
    match py_natural_scalar(obj)? {
        Some(natural) => uni_plugin::convert::scalar_to_declared(natural, dt, callee, slot)
            .map_err(|e| FnError::new(0x83, e.to_string()).with_cause(e)),
        None => py_to_scalar(obj, dt),
    }
}

/// Decode a Python value into a [`ScalarValue`] typed by `dt`.
///
/// `None` Python values become typed-null scalars
/// (`Float64(None)`, `Int64(None)`, etc.).
///
/// # Errors
///
/// Returns [`FnError`] when the Python value cannot be extracted as
/// the expected primitive type, or `dt` is outside the v1 supported
/// set.
pub fn py_to_scalar(obj: &Bound<'_, PyAny>, dt: &DataType) -> Result<ScalarValue, FnError> {
    /// One match arm per primitive: extract the Rust type, wrap in the scalar.
    macro_rules! arm {
        ($variant:ident, $rust_ty:ty, $label:literal) => {{
            let v: $rust_ty = obj
                .extract()
                .map_err(|e| FnError::new(0x83, format!(concat!("py→", $label, ": {}"), e)))?;
            Ok(ScalarValue::$variant(Some(v)))
        }};
    }
    if obj.is_none() {
        return Ok(match dt {
            DataType::Float64 => ScalarValue::Float64(None),
            DataType::Int64 => ScalarValue::Int64(None),
            DataType::Utf8 => ScalarValue::Utf8(None),
            DataType::Boolean => ScalarValue::Boolean(None),
            other => {
                return Err(FnError::new(
                    0x83,
                    format!("PyO3 py_to_scalar: unsupported `None` for `{other}`"),
                ));
            }
        });
    }
    match dt {
        DataType::Float64 => arm!(Float64, f64, "f64"),
        DataType::Int64 => arm!(Int64, i64, "i64"),
        DataType::Utf8 => arm!(Utf8, String, "utf8"),
        DataType::Boolean => arm!(Boolean, bool, "bool"),
        other => Err(FnError::new(
            0x83,
            format!(
                "PyO3 py_to_scalar: return type `{other}` not yet supported \
             (v1 covers Float64/Int64/Utf8/Boolean)"
            ),
        )),
    }
}

/// Map a `PyErr` into an `FnError` in the `0x82–0x8F` family.
///
/// `label` is an optional adapter-kind prefix (`""`, `"aggregate "`,
/// `"procedure "`) inserted before the qname so messages stay
/// distinguishable across the three adapters. Acquires the GIL to
/// capture the exception `repr` and traceback (best effort).
pub fn classify_pyerr(code: u32, label: &str, qname: &str, e: PyErr) -> FnError {
    Python::attach(|py| {
        let traceback = e
            .traceback(py)
            .and_then(|tb| tb.format().ok())
            .unwrap_or_default();
        let value = e.value(py);
        let msg = value
            .repr()
            .map(|r| r.to_string())
            .unwrap_or_else(|_| e.to_string());
        FnError::new(code, format!("PyO3 {label}`{qname}`: {msg}\n{traceback}"))
    })
}

/// Per-batch / per-column output builder over the v1 primitive set
/// (Float64/Int64/Utf8/Boolean).
///
/// Shared by the row-mode scalar adapter and the procedure adapter:
/// both build one Arrow array per output column from Python values,
/// extracting the same Rust primitives and treating Python `None` as a
/// typed null.
#[derive(Debug)]
pub enum PrimitiveColumnBuilder {
    /// `Float64` column builder.
    Float64(Float64Builder),
    /// `Int64` column builder.
    Int64(Int64Builder),
    /// `Utf8` column builder.
    Utf8(StringBuilder),
    /// `Boolean` column builder.
    Boolean(BooleanBuilder),
}

impl PrimitiveColumnBuilder {
    /// Construct a builder for `dt` with the given initial capacity.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] when `dt` is outside the v1 supported set.
    /// `error_code` and `context` tailor the message to the caller
    /// (scalar return type vs. procedure yield type).
    pub fn new(
        dt: &DataType,
        capacity: usize,
        error_code: u32,
        context: &str,
    ) -> Result<Self, FnError> {
        Ok(match dt {
            DataType::Float64 => Self::Float64(Float64Builder::with_capacity(capacity)),
            DataType::Int64 => Self::Int64(Int64Builder::with_capacity(capacity)),
            DataType::Utf8 => Self::Utf8(StringBuilder::with_capacity(capacity, 0)),
            DataType::Boolean => Self::Boolean(BooleanBuilder::with_capacity(capacity)),
            other => {
                return Err(FnError::new(
                    error_code,
                    format!(
                        "{context} `{other}` not yet supported \
                         (v1 covers Float64/Int64/Utf8/Boolean)"
                    ),
                ));
            }
        })
    }

    /// Append a typed null.
    pub fn push_null(&mut self) {
        match self {
            Self::Float64(b) => b.append_null(),
            Self::Int64(b) => b.append_null(),
            Self::Utf8(b) => b.append_null(),
            Self::Boolean(b) => b.append_null(),
        }
    }

    /// Append a Python value, extracting the matching Rust primitive.
    ///
    /// A Python `None` appends a typed null. Extraction failures are
    /// mapped through [`classify_pyerr`] with `code`/`label`/`qname`.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] when the Python value cannot be extracted as
    /// the builder's primitive type.
    pub fn push_py(
        &mut self,
        value: &Bound<'_, PyAny>,
        code: u32,
        label: &str,
        qname: &str,
    ) -> Result<(), FnError> {
        if value.is_none() {
            self.push_null();
            return Ok(());
        }
        // A number crosses into a numeric column under the plugin-boundary
        // contract (`py_to_declared`): no `int` above 2^53 rounded into a
        // float, no `bool` read as 0 or 1.
        let numeric = |dt: DataType| {
            let kind = if label.starts_with("procedure") {
                uni_plugin::convert::CalleeKind::Procedure
            } else if label.starts_with("aggregate") {
                uni_plugin::convert::CalleeKind::Aggregate
            } else {
                uni_plugin::convert::CalleeKind::Function
            };
            py_to_declared(
                value,
                &dt,
                &uni_plugin::convert::Callee::new(kind, qname),
                uni_plugin::convert::Slot::Result,
            )
            .map_err(|e| FnError::new(code, e.message))
        };
        match self {
            Self::Float64(b) => match numeric(DataType::Float64)? {
                ScalarValue::Float64(Some(v)) => b.append_value(v),
                _ => b.append_null(),
            },
            Self::Int64(b) => match numeric(DataType::Int64)? {
                ScalarValue::Int64(Some(v)) => b.append_value(v),
                _ => b.append_null(),
            },
            Self::Utf8(b) => {
                let v: String = value
                    .extract()
                    .map_err(|e| classify_pyerr(code, label, qname, e))?;
                b.append_value(v);
            }
            Self::Boolean(b) => {
                let v: bool = value
                    .extract()
                    .map_err(|e| classify_pyerr(code, label, qname, e))?;
                b.append_value(v);
            }
        }
        Ok(())
    }

    /// Bytes of the values so far.
    #[must_use]
    pub fn byte_len(&self) -> usize {
        match self {
            Self::Float64(b) => size_of_val(b.values_slice()),
            Self::Int64(b) => size_of_val(b.values_slice()),
            Self::Utf8(b) => b.values_slice().len() + size_of_val(b.offsets_slice()),
            Self::Boolean(b) => b.len().div_ceil(8),
        }
    }

    /// Finish the builder, producing the column array.
    #[must_use]
    pub fn finish(self) -> ArrayRef {
        match self {
            Self::Float64(mut b) => Arc::new(b.finish()),
            Self::Int64(mut b) => Arc::new(b.finish()),
            Self::Utf8(mut b) => Arc::new(b.finish()),
            Self::Boolean(mut b) => Arc::new(b.finish()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uni_plugin::convert::{Callee, CalleeKind, Slot};

    fn convert(src: &str, dt: &DataType) -> Result<ScalarValue, FnError> {
        Python::initialize();
        Python::attach(|py| {
            let code = std::ffi::CString::new(src).unwrap();
            let value = py.eval(code.as_c_str(), None, None).unwrap();
            py_to_declared(
                &value,
                dt,
                &Callee::new(CalleeKind::Function, "py.f"),
                Slot::Result,
            )
        })
    }

    /// A Python result converts to its declared type exactly or is a typed
    /// error: an `int` above 2^53 is not rounded into a float, `True` is not
    /// read as 1, a fractional float is not an integer.
    #[test]
    fn python_results_convert_exactly_or_fail() {
        assert_eq!(
            convert("3", &DataType::Float64).unwrap(),
            ScalarValue::Float64(Some(3.0))
        );
        assert_eq!(
            convert("4.0", &DataType::Int64).unwrap(),
            ScalarValue::Int64(Some(4))
        );
        assert_eq!(
            convert("None", &DataType::Int64).unwrap(),
            ScalarValue::Int64(None)
        );
        for (src, dt, code) in [
            ("2**53 + 1", DataType::Float64, "InvalidReturnValue"),
            ("2.5", DataType::Int64, "InvalidReturnValue"),
            ("True", DataType::Int64, "InvalidReturnType"),
            ("True", DataType::Float64, "InvalidReturnType"),
            ("'x'", DataType::Int64, "InvalidReturnType"),
        ] {
            let err = convert(src, &dt).expect_err(src).to_string();
            assert!(err.contains(code) && err.contains("py.f"), "{src}: {err}");
        }
    }
}
