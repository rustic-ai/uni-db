//! Shared helpers used by the scalar / aggregate / procedure adapters
//! for marshaling per-row values between Arrow arrays and Python objects.

#![cfg(feature = "pyo3")]

use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, BooleanBuilder, Float64Builder, Int64Builder, LargeBinaryBuilder, StringBuilder,
};
use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow_schema::DataType;
use datafusion::logical_expr::Volatility;
use datafusion::scalar::ScalarValue;
use pyo3::IntoPyObjectExt;
use pyo3::prelude::*;
use pyo3::types::{PyAnyMethods, PyTracebackMethods};

use uni_common::Value;
use uni_common::value::TemporalType;
use uni_plugin::convert::{Callee, CalleeKind, Slot};
use uni_plugin::errors::FnError;
use uni_plugin::traits::scalar::ArgType;

use crate::temporal::{temporal_from_py, temporal_to_py};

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

/// A type a Python plugin names for an argument or a result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeclaredType {
    /// A number, a string or a boolean, in an Arrow column of its type.
    Primitive(DataType),
    /// A date, time or duration.
    ///
    /// It travels as an encoded value ([`ArgType::CypherValue`]), which holds
    /// every one exactly, and the adapter checks that it is of this type.
    Temporal(TemporalType),
}

impl DeclaredType {
    /// The type a manifest or a decorator names, or `None` for an unknown name.
    ///
    /// Dates, times and durations have the names of Cypher's functions for
    /// them.
    #[must_use]
    pub fn from_name(name: &str) -> Option<Self> {
        let temporal = match name.trim().to_ascii_lowercase().as_str() {
            "date" => TemporalType::Date,
            "localtime" => TemporalType::LocalTime,
            "time" => TemporalType::Time,
            "localdatetime" => TemporalType::LocalDateTime,
            "datetime" => TemporalType::DateTime,
            "duration" => TemporalType::Duration,
            _ => return type_name_to_datatype(name).map(Self::Primitive),
        };
        Some(Self::Temporal(temporal))
    }

    /// The type to register with the host.
    #[must_use]
    pub fn arg_type(&self) -> ArgType {
        match self {
            Self::Primitive(dt) => ArgType::Primitive(dt.clone()),
            Self::Temporal(_) => ArgType::CypherValue,
        }
    }

    /// The type of the Arrow column that carries it.
    #[must_use]
    pub fn arrow(&self) -> DataType {
        match self {
            Self::Primitive(dt) => dt.clone(),
            Self::Temporal(_) => DataType::LargeBinary,
        }
    }

    /// Which date, time or duration it is, or `None` for a primitive.
    #[must_use]
    pub fn temporal(&self) -> Option<TemporalType> {
        match self {
            Self::Primitive(_) => None,
            Self::Temporal(kind) => Some(*kind),
        }
    }
}

/// The arguments and outputs that are dates, times or durations.
///
/// The signature registered with the host says of these only that they are
/// values. An index past the end is of no such type.
#[derive(Debug, Clone, Default)]
pub struct TemporalSlots {
    args: Vec<Option<TemporalType>>,
    outputs: Vec<Option<TemporalType>>,
}

impl TemporalSlots {
    /// Those among the declared arguments and outputs.
    #[must_use]
    pub fn of(args: &[DeclaredType], outputs: &[DeclaredType]) -> Self {
        let temporal = |types: &[DeclaredType]| types.iter().map(DeclaredType::temporal).collect();
        Self {
            args: temporal(args),
            outputs: temporal(outputs),
        }
    }

    /// The declared type of argument `i`, registered as `registered`.
    ///
    /// # Errors
    ///
    /// Returns [`FnError`] for an argument that is not declared, or of a type
    /// no Python plugin can name.
    pub fn arg(&self, i: usize, registered: Option<&ArgType>) -> Result<DeclaredType, FnError> {
        let named = self.args.get(i).copied().flatten();
        declared_type(named, registered, &format!("argument {i}"))
    }

    /// The declared type of output `i`, registered as `registered`.
    ///
    /// # Errors
    ///
    /// As [`Self::arg`].
    pub fn output(&self, i: usize, registered: &ArgType) -> Result<DeclaredType, FnError> {
        let named = self.outputs.get(i).copied().flatten();
        declared_type(named, Some(registered), &format!("result {i}"))
    }
}

fn declared_type(
    temporal: Option<TemporalType>,
    registered: Option<&ArgType>,
    what: &str,
) -> Result<DeclaredType, FnError> {
    match (temporal, registered) {
        (Some(kind), _) => Ok(DeclaredType::Temporal(kind)),
        (None, Some(ArgType::Primitive(dt))) => Ok(DeclaredType::Primitive(dt.clone())),
        (None, Some(other)) => Err(FnError::new(
            0x80,
            format!("PyO3 plugin: {what} is of unsupported type {other:?}"),
        )),
        (None, None) => Err(FnError::new(
            0x80,
            format!("PyO3 plugin: {what} is not declared"),
        )),
    }
}

/// The type `kind` as a query writes it.
fn cypher_name(kind: TemporalType) -> &'static str {
    match kind {
        TemporalType::Date => "DATE",
        TemporalType::LocalTime => "LOCAL TIME",
        TemporalType::Time => "TIME",
        TemporalType::LocalDateTime => "LOCAL DATETIME",
        TemporalType::DateTime => "DATETIME",
        TemporalType::Duration => "DURATION",
        TemporalType::Btic => "BTIC",
    }
}

/// The `TypeError` of the plugin-boundary contract, carrying its engine error.
fn refused(message: String) -> FnError {
    let cause = uni_plugin::convert::refusal(message.clone());
    FnError::new(FnError::CODE_TYPE_COERCION, message).with_cause(cause)
}

/// The Python object for `value`, passed where `kind` is declared.
///
/// `NULL` is `None`.
///
/// # Errors
///
/// `TypeError: InvalidArgumentType` for a value of another type: a string is
/// not read as a date, nor a local datetime as one with a zone.
pub fn temporal_argument_to_py<'py>(
    py: Python<'py>,
    value: &Value,
    kind: TemporalType,
    callee: &Callee<'_>,
    slot: Slot<'_>,
) -> Result<Bound<'py, PyAny>, FnError> {
    match value {
        Value::Null => Ok(py.None().into_bound(py)),
        Value::Temporal(temporal) if temporal.temporal_type() == kind => {
            temporal_to_py(py, temporal)
                .map_err(|e| FnError::new(0x83, format!("{callee}: {slot}: {e}")))
        }
        other => {
            let declared = cypher_name(kind);
            let actual = match other {
                Value::Temporal(temporal) => cypher_name(temporal.temporal_type()),
                other => other.type_name(),
            };
            Err(refused(format!(
                "TypeError: InvalidArgumentType - {callee}: {slot} declares {declared} but \
                 receives {actual} ({other}), which does not convert to it"
            )))
        }
    }
}

/// The Python object for the argument cell in `row` of `arr`, declared as `ty`.
///
/// # Errors
///
/// As [`scalar_to_py`] and [`temporal_argument_to_py`].
pub fn argument_to_py<'py>(
    py: Python<'py>,
    arr: &dyn Array,
    row: usize,
    ty: &DeclaredType,
    callee: &Callee<'_>,
    slot: Slot<'_>,
) -> Result<Bound<'py, PyAny>, FnError> {
    match ty {
        DeclaredType::Primitive(dt) => scalar_to_py(py, arr, row, dt),
        DeclaredType::Temporal(kind) => {
            let value = uni_plugin::convert::array_value(arr, row)?;
            temporal_argument_to_py(py, &value, *kind, callee, slot)
        }
    }
}

/// The encoding of what a Python function returned where `kind` is declared.
///
/// # Errors
///
/// `TypeError: InvalidReturnType` for an object of another type, and
/// `TypeError: InvalidReturnValue` for one the database cannot hold (a
/// datetime out of range, a zone without a name).
fn temporal_result(
    obj: &Bound<'_, PyAny>,
    kind: TemporalType,
    callee: &Callee<'_>,
    slot: Slot<'_>,
) -> Result<Vec<u8>, FnError> {
    let read = temporal_from_py(obj).map_err(|e| {
        refused(format!(
            "TypeError: InvalidReturnValue - {callee}: {slot}: {e}"
        ))
    })?;
    let actual = match read {
        Some(temporal) if temporal.temporal_type() == kind => {
            return Ok(uni_common::cypher_value_codec::encode(&Value::Temporal(
                temporal,
            )));
        }
        Some(temporal) => format!("{} ({temporal})", cypher_name(temporal.temporal_type())),
        None => format!("a Python {}", obj.get_type()),
    };
    let declared = cypher_name(kind);
    Err(refused(format!(
        "TypeError: InvalidReturnType - {callee}: {slot} is declared {declared} but the callee \
         returned {actual}, which does not convert to it"
    )))
}

/// The scalar of what a Python function returned, declared as `ty`.
///
/// # Errors
///
/// As [`py_to_declared`]; for a date, time or duration, a `TypeError` for an
/// object of another type or one the database cannot hold.
pub fn result_to_scalar(
    obj: &Bound<'_, PyAny>,
    ty: &DeclaredType,
    callee: &Callee<'_>,
    slot: Slot<'_>,
) -> Result<ScalarValue, FnError> {
    match ty {
        DeclaredType::Primitive(dt) => py_to_declared(obj, dt, callee, slot),
        DeclaredType::Temporal(_) if obj.is_none() => Ok(ScalarValue::LargeBinary(None)),
        DeclaredType::Temporal(kind) => {
            temporal_result(obj, *kind, callee, slot).map(|b| ScalarValue::LargeBinary(Some(b)))
        }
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
    callee: &Callee<'_>,
    slot: Slot<'_>,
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

/// Per-batch / per-column output builder over the declared types: the
/// primitive set (Float64/Int64/Utf8/Boolean) and dates, times and durations.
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
    /// Column of encoded values of one date, time or duration type.
    Temporal(LargeBinaryBuilder, TemporalType),
}

impl PrimitiveColumnBuilder {
    /// Construct a builder for the declared type `ty`, as [`Self::new`] does.
    ///
    /// # Errors
    ///
    /// As [`Self::new`].
    pub fn declared(
        ty: &DeclaredType,
        capacity: usize,
        error_code: u32,
        context: &str,
    ) -> Result<Self, FnError> {
        match ty {
            DeclaredType::Primitive(dt) => Self::new(dt, capacity, error_code, context),
            DeclaredType::Temporal(kind) => Ok(Self::Temporal(
                LargeBinaryBuilder::with_capacity(capacity, 0),
                *kind,
            )),
        }
    }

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
            Self::Temporal(b, _) => b.append_null(),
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
        let kind = if label.starts_with("procedure") {
            CalleeKind::Procedure
        } else if label.starts_with("aggregate") {
            CalleeKind::Aggregate
        } else {
            CalleeKind::Function
        };
        let callee = Callee::new(kind, qname);
        let numeric = |dt: DataType| {
            py_to_declared(value, &dt, &callee, Slot::Result)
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
            Self::Temporal(b, kind) => {
                b.append_value(temporal_result(value, *kind, &callee, Slot::Result)?);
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
            Self::Temporal(b, _) => b.values_slice().len() + size_of_val(b.offsets_slice()),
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
            Self::Temporal(mut b, _) => Arc::new(b.finish()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
