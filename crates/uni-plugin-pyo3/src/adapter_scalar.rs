//! Scalar function adapter — turns a Python callable into an
//! [`uni_plugin::traits::scalar::ScalarPluginFn`].
//!
//! Two modes (proposal §5.4):
//!
//! - **Vectorized** (`vectorized: true`): one [`Python::attach`] per
//!   batch; the user fn receives one PyArrow Array per input column
//!   and returns one PyArrow Array. Marshalling is zero-copy via the
//!   Arrow PyCapsule Interface ([`crate::arrow_bridge`]).
//!
//! - **Row-by-row** (`vectorized: false`): one [`Python::attach`] per
//!   batch (we hold the GIL across all rows in the batch — design
//!   decision in `plans/magical-rolling-pinwheel.md` §design #6);
//!   inside the closure the host iterates rows and calls the Python
//!   fn once per row with native Python scalar args.
//!
//! Both modes serialize on the global GIL — see proposal §5.4.1 for
//! the operational discussion.

#![cfg(feature = "pyo3")]

use std::sync::Arc;

use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use datafusion::logical_expr::ColumnarValue;
use pyo3::prelude::*;
use pyo3::types::{PyAnyMethods, PyTuple};
use smol_str::SmolStr;

use uni_plugin::convert::{Callee, Slot};
use uni_plugin::errors::FnError;
use uni_plugin::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};

use crate::adapter_scalar_helpers::{
    DeclaredType, PrimitiveColumnBuilder, TemporalSlots, argument_to_py, classify_pyerr,
};
use crate::arrow_bridge::{arrow_array_to_pyarrow, assert_array_datatype, pyarrow_to_arrow_array};
use crate::runtime::PyPluginRuntime;
use crate::watchdog::{CHECK_ROWS, run_guest};

/// Scalar plugin adapter dispatching to a Python callable held in
/// [`PyPluginRuntime`].
#[derive(Debug)]
pub struct PyScalarFn {
    runtime: Arc<PyPluginRuntime>,
    local_name: SmolStr,
    signature: FnSignature,
    vectorized: bool,
    temporals: TemporalSlots,
}

impl PyScalarFn {
    /// Construct a row-mode scalar adapter.
    #[must_use]
    pub fn new(
        runtime: Arc<PyPluginRuntime>,
        local_name: impl Into<SmolStr>,
        signature: FnSignature,
    ) -> Self {
        Self {
            runtime,
            local_name: local_name.into(),
            signature,
            vectorized: false,
            temporals: TemporalSlots::default(),
        }
    }

    /// Construct a vectorized scalar adapter — Python sees PyArrow
    /// Arrays per column and returns a PyArrow Array.
    #[must_use]
    pub fn new_vectorized(
        runtime: Arc<PyPluginRuntime>,
        local_name: impl Into<SmolStr>,
        signature: FnSignature,
    ) -> Self {
        Self {
            runtime,
            local_name: local_name.into(),
            signature,
            vectorized: true,
            temporals: TemporalSlots::default(),
        }
    }

    /// Says which arguments, and whether the result, are dates, times or
    /// durations. Only the row mode takes any.
    pub(crate) fn with_temporals(mut self, temporals: TemporalSlots) -> Self {
        self.temporals = temporals;
        self
    }

    fn return_datatype(&self) -> Result<DataType, FnError> {
        match &self.signature.returns {
            ArgType::Primitive(dt) => Ok(dt.clone()),
            other => Err(FnError::new(
                0x80,
                format!("PyO3 scalar adapter only supports primitive returns, got {other:?}"),
            )),
        }
    }

    fn lookup_callable(&self) -> Result<Py<PyAny>, FnError> {
        self.runtime.get(self.local_name.as_str()).ok_or_else(|| {
            FnError::new(
                0x82,
                format!(
                    "python callable `{}` not in runtime `{}`",
                    self.local_name,
                    self.runtime.plugin_id.as_str()
                ),
            )
        })
    }
}

impl ScalarPluginFn for PyScalarFn {
    fn signature(&self) -> &FnSignature {
        &self.signature
    }

    fn invoke(&self, args: &[ColumnarValue], rows: usize) -> Result<ColumnarValue, FnError> {
        if self.vectorized {
            self.invoke_vectorized(args, rows)
        } else {
            self.invoke_row(args, rows)
        }
    }
}

impl PyScalarFn {
    fn invoke_vectorized(
        &self,
        args: &[ColumnarValue],
        rows: usize,
    ) -> Result<ColumnarValue, FnError> {
        let callable = self.lookup_callable()?;
        let ret_ty = self.return_datatype()?;
        let arr_args = materialize_args(args, rows)?;

        let local_name = self.local_name.clone();
        let mut guest = self.runtime.limits.begin()?;
        let result_arr = run_guest(&mut guest, |py, guest| -> Result<ArrayRef, FnError> {
            let py_args: Vec<Bound<'_, PyAny>> = arr_args
                .iter()
                .map(|arr| {
                    arrow_array_to_pyarrow(py, arr.as_ref())
                        .map_err(|e| FnError::new(0x83, e.to_string()))
                })
                .collect::<Result<_, FnError>>()?;
            let bound = callable.bind(py);
            let tuple = PyTuple::new(py, py_args)
                .map_err(|e| classify_pyerr(0x820, "", local_name.as_str(), e))?;
            let result = bound
                .call1(tuple)
                .map_err(|e| classify_pyerr(0x820, "", local_name.as_str(), e))?;
            let array = pyarrow_to_arrow_array(py, &result)
                .map_err(|e| FnError::new(0x84, e.to_string()))?;
            assert_array_datatype(array.as_ref(), &ret_ty)
                .map_err(|e| FnError::new(0x85, e.to_string()))?;
            if array.len() != rows {
                return Err(FnError::new(
                    0x86,
                    format!(
                        "PyO3 vectorized `{}` returned {} rows, expected {}",
                        local_name,
                        array.len(),
                        rows
                    ),
                ));
            }
            let bytes = array
                .to_data()
                .get_slice_memory_size()
                .map_err(|e| FnError::new(0x84, e.to_string()))?;
            guest.add_output(bytes)?;
            Ok(array)
        })?;
        Ok(ColumnarValue::Array(result_arr))
    }

    fn invoke_row(&self, args: &[ColumnarValue], rows: usize) -> Result<ColumnarValue, FnError> {
        let callable = self.lookup_callable()?;
        let ret_ty = self.temporals.output(0, &self.signature.returns)?;
        let arr_args = materialize_args(args, rows)?;
        let arg_types: Vec<DeclaredType> = (0..args.len())
            .map(|i| self.temporals.arg(i, self.signature.args.get(i)))
            .collect::<Result<_, FnError>>()?;
        let null_handling = self.signature.null_handling;
        let local_name = self.local_name.clone();
        let callee = Callee::function(local_name.as_str());

        let mut guest = self.runtime.limits.begin()?;
        run_guest(&mut guest, |py, guest| -> Result<ColumnarValue, FnError> {
            let bound = callable.bind(py);
            let mut out = PrimitiveColumnBuilder::declared(
                &ret_ty,
                rows,
                0x83,
                "PyO3 row-mode: return type",
            )?;
            let mut counted = 0;
            for row in 0..rows {
                if row.is_multiple_of(CHECK_ROWS) {
                    guest.check()?;
                }
                // Build per-row Python args. Propagate NULLs by short-
                // circuiting to null output when any arg is null and
                // `PropagateNulls` is set.
                let mut py_args: Vec<Bound<'_, PyAny>> = Vec::with_capacity(args.len());
                let mut short_circuit = false;
                for (i, arr) in arr_args.iter().enumerate() {
                    if arr.is_null(row) {
                        match null_handling {
                            NullHandling::PropagateNulls => {
                                short_circuit = true;
                                break;
                            }
                            NullHandling::UserHandled => {
                                py_args.push(py.None().into_bound(py));
                            }
                        }
                    } else {
                        let v = argument_to_py(
                            py,
                            arr.as_ref(),
                            row,
                            &arg_types[i],
                            &callee,
                            Slot::Arg(i),
                        )?;
                        py_args.push(v);
                    }
                }
                if short_circuit {
                    out.push_null();
                    continue;
                }
                let tuple = PyTuple::new(py, py_args)
                    .map_err(|e| classify_pyerr(0x820, "", local_name.as_str(), e))?;
                let result = bound
                    .call1(tuple)
                    .map_err(|e| classify_pyerr(0x820, "", local_name.as_str(), e))?;
                out.push_py(&result, 0x820, "", &local_name)?;
                let bytes = out.byte_len();
                guest.add_output(bytes - counted)?;
                counted = bytes;
            }
            Ok(ColumnarValue::Array(out.finish()))
        })
    }
}

/// Materialize each ColumnarValue as an `ArrayRef` of length `rows`.
fn materialize_args(args: &[ColumnarValue], rows: usize) -> Result<Vec<ArrayRef>, FnError> {
    args.iter()
        .map(|cv| match cv {
            ColumnarValue::Array(a) => Ok(a.clone()),
            ColumnarValue::Scalar(s) => s
                .to_array_of_size(rows)
                .map_err(|e| FnError::new(0x83, format!("scalar→array: {e}"))),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float64Array, LargeBinaryArray};
    use datafusion::logical_expr::Volatility;
    use std::ffi::CString;

    use uni_plugin::PluginId;

    fn ensure_python() -> bool {
        Python::initialize();
        true
    }

    /// Whether the *embedded* interpreter can import `pyarrow`.
    ///
    /// The vectorized scalar path hands the guest an Arrow array, and a guest
    /// that wants to compute on it needs `pyarrow` — that is a real part of the
    /// contract, not a test artifact. But pyo3's `auto-initialize` links the
    /// system interpreter, whose `sys.path` does not include the project venv,
    /// so a bare local checkout has the package installed and still cannot see
    /// it. Skip loudly there and enforce it in CI (`pr.yml`, the pyo3 step in
    /// the Python job), rather than failing every local run with an unrelated
    /// `ModuleNotFoundError` — which is how these tests stayed broken while
    /// looking like a pyo3-version problem.
    fn have_pyarrow() -> bool {
        Python::initialize();
        let ok = Python::attach(|py| py.import("pyarrow").is_ok());
        if !ok {
            eprintln!(
                "SKIPPED: the embedded interpreter cannot import `pyarrow`.\n\
                 Run with: PYTHONPATH=$(cd bindings/uni-db && uv run python -c \
                 'import site; print(site.getsitepackages()[0])')"
            );
        }
        ok
    }

    fn runtime_with_python_fn(name: &str, body: &str) -> Arc<PyPluginRuntime> {
        let rt = PyPluginRuntime::new(PluginId::new("ai.test.pyo3"));
        Python::attach(|py| {
            let code = CString::new(format!("def {name}{body}\n")).unwrap();
            let module = pyo3::types::PyModule::from_code(
                py,
                code.as_c_str(),
                std::ffi::CString::new("test_module.py").unwrap().as_c_str(),
                std::ffi::CString::new("test_module").unwrap().as_c_str(),
            )
            .expect("module compiles");
            let fn_obj = module.getattr(name).expect("function defined").unbind();
            rt.insert(name, fn_obj);
        });
        rt
    }

    fn float_sig(args: usize) -> FnSignature {
        FnSignature::new(
            (0..args)
                .map(|_| ArgType::Primitive(DataType::Float64))
                .collect(),
            ArgType::Primitive(DataType::Float64),
            Volatility::Immutable,
        )
    }

    #[test]
    fn scalar_vec_two_floats_add() {
        // This guest body computes with `pyarrow`, so it needs the package in
        // the *embedded* interpreter — see `have_pyarrow`.
        if !have_pyarrow() {
            return;
        }
        let rt = runtime_with_python_fn(
            "add",
            "(x, y):\n    import pyarrow.compute as pc\n    return pc.add(x, y)",
        );
        let adapter = PyScalarFn::new_vectorized(rt, "add", float_sig(2));
        let a: ArrayRef = Arc::new(Float64Array::from(vec![1.0_f64, 2.0, 3.0]));
        let b: ArrayRef = Arc::new(Float64Array::from(vec![10.0_f64, 20.0, 30.0]));
        let out = adapter
            .invoke(&[ColumnarValue::Array(a), ColumnarValue::Array(b)], 3)
            .expect("invoke");
        let arr = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array"),
        };
        let f = arr.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((f.value(0) - 11.0).abs() < 1e-12);
        assert!((f.value(2) - 33.0).abs() < 1e-12);
    }

    #[test]
    fn scalar_row_two_floats_add() {
        if !ensure_python() {
            return;
        }
        let rt = runtime_with_python_fn("add_row", "(x, y):\n    return x + y");
        let adapter = PyScalarFn::new(rt, "add_row", float_sig(2));
        let a: ArrayRef = Arc::new(Float64Array::from(vec![1.0_f64, 2.0, 3.0]));
        let b: ArrayRef = Arc::new(Float64Array::from(vec![0.5_f64, 0.25, 0.125]));
        let out = adapter
            .invoke(&[ColumnarValue::Array(a), ColumnarValue::Array(b)], 3)
            .expect("invoke");
        let arr = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array"),
        };
        let f = arr.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!((f.value(0) - 1.5).abs() < 1e-12);
        assert!((f.value(1) - 2.25).abs() < 1e-12);
        assert!((f.value(2) - 3.125).abs() < 1e-12);
    }

    #[test]
    fn scalar_row_propagates_nulls() {
        if !ensure_python() {
            return;
        }
        let rt = runtime_with_python_fn("noop", "(x):\n    return x * 2.0");
        let adapter = PyScalarFn::new(
            rt,
            "noop",
            FnSignature::new(
                vec![ArgType::Primitive(DataType::Float64)],
                ArgType::Primitive(DataType::Float64),
                Volatility::Immutable,
            ),
        );
        let a: ArrayRef = Arc::new(Float64Array::from(vec![Some(1.0), None, Some(3.0)]));
        let out = adapter
            .invoke(&[ColumnarValue::Array(a)], 3)
            .expect("invoke");
        let arr = match out {
            ColumnarValue::Array(a) => a,
            _ => panic!("expected array"),
        };
        let f = arr.as_any().downcast_ref::<Float64Array>().unwrap();
        assert!(!f.is_null(0));
        assert!(f.is_null(1));
        assert!(!f.is_null(2));
        assert!((f.value(2) - 6.0).abs() < 1e-12);
    }

    #[test]
    fn scalar_python_exception_maps_to_fnerror() {
        if !ensure_python() {
            return;
        }
        let rt = runtime_with_python_fn("boom", "(x):\n    raise ValueError('nope: ' + str(x))");
        let adapter = PyScalarFn::new(
            rt,
            "boom",
            FnSignature::new(
                vec![ArgType::Primitive(DataType::Float64)],
                ArgType::Primitive(DataType::Float64),
                Volatility::Immutable,
            ),
        );
        let a: ArrayRef = Arc::new(Float64Array::from(vec![42.0_f64]));
        let err = adapter.invoke(&[ColumnarValue::Array(a)], 1).unwrap_err();
        let msg = err.message;
        assert!(msg.contains("ValueError"), "unexpected msg: {msg}");
        assert!(msg.contains("nope"));
    }

    #[test]
    fn scalar_vec_returns_wrong_length_errors() {
        // This guest body computes with `pyarrow`, so it needs the package in
        // the *embedded* interpreter — see `have_pyarrow`.
        if !have_pyarrow() {
            return;
        }
        // Python returns a single-element array — adapter must surface as FnError.
        let rt = runtime_with_python_fn(
            "shrink",
            "(x):\n    import pyarrow as pa\n    return pa.array([99.0])",
        );
        let adapter = PyScalarFn::new_vectorized(rt, "shrink", float_sig(1));
        let a: ArrayRef = Arc::new(Float64Array::from(vec![1.0_f64, 2.0, 3.0]));
        let err = adapter.invoke(&[ColumnarValue::Array(a)], 3).unwrap_err();
        assert!(
            err.message.contains("returned 1 rows, expected 3"),
            "expected a row-count mismatch, got: {}",
            err.message
        );
    }

    #[test]
    fn missing_callable_errors() {
        if !ensure_python() {
            return;
        }
        let rt = PyPluginRuntime::new(PluginId::new("ai.test.empty"));
        let adapter = PyScalarFn::new(rt, "nope", float_sig(1));
        let a: ArrayRef = Arc::new(Float64Array::from(vec![1.0_f64]));
        let err = adapter.invoke(&[ColumnarValue::Array(a)], 1).unwrap_err();
        assert!(err.message.contains("`nope` not in runtime"));
    }

    fn encoded(value: &uni_common::Value) -> Vec<u8> {
        uni_common::cypher_value_codec::encode(value)
    }

    fn duration(months: i64, days: i64, nanos: i64) -> uni_common::Value {
        uni_common::Value::Temporal(uni_common::value::TemporalValue::Duration {
            months,
            days,
            nanos,
        })
    }

    /// A function of durations: `args` and the result are declared as such.
    fn duration_fn(body: &str, handling: NullHandling) -> PyScalarFn {
        let rt = runtime_with_python_fn("f", body);
        let declared = DeclaredType::from_name("duration").unwrap();
        let mut signature = FnSignature::new(
            vec![declared.arg_type()],
            declared.arg_type(),
            Volatility::Immutable,
        );
        signature.null_handling = handling;
        let declared = std::slice::from_ref(&declared);
        PyScalarFn::new(rt, "f", signature).with_temporals(TemporalSlots::of(declared, declared))
    }

    fn call(f: &PyScalarFn, cells: Vec<Option<Vec<u8>>>) -> Result<Vec<Option<Vec<u8>>>, FnError> {
        let rows = cells.len();
        let column: ArrayRef = Arc::new(cells.into_iter().collect::<LargeBinaryArray>());
        let ColumnarValue::Array(out) = f.invoke(&[ColumnarValue::Array(column)], rows)? else {
            panic!("expected an array");
        };
        let out = out.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
        Ok(out.iter().map(|cell| cell.map(<[u8]>::to_vec)).collect())
    }

    #[test]
    fn durations_cross_without_losing_a_count() {
        let _types = crate::test_types::installed();
        let same = duration_fn("(d):\n    return d", NullHandling::PropagateNulls);
        let cells: Vec<_> = [
            Some(duration(1, 2, 3)),
            None,
            Some(duration(0, 0, 86_400_000_000_000)),
            Some(duration(0, 1, 0)),
        ]
        .iter()
        .map(|value| value.as_ref().map(encoded))
        .collect();
        assert_eq!(call(&same, cells.clone()).unwrap(), cells);

        // A NULL reaches a function that handles it as `None`.
        let handled = duration_fn(
            "(d):\n    import datetime\n    return d or datetime.timedelta(1)",
            NullHandling::UserHandled,
        );
        let day = Some(encoded(&duration(0, 1, 0)));
        let null = Some(encoded(&uni_common::Value::Null));
        assert_eq!(
            call(&handled, vec![None, null]).unwrap(),
            [day.clone(), day]
        );
    }

    #[test]
    fn another_type_than_the_declared_one_is_refused() {
        let _types = crate::test_types::installed();
        let same = duration_fn("(d):\n    return d", NullHandling::PropagateNulls);
        let text = encoded(&uni_common::Value::String("P1D".to_owned()));
        let error = call(&same, vec![Some(text)]).unwrap_err().message;
        assert!(error.contains("InvalidArgumentType"), "{error}");
        assert!(error.contains("DURATION"), "{error}");

        for body in [
            "(d):\n    return 1",
            "(d):\n    import datetime\n    return datetime.date(2024, 1, 1)",
        ] {
            let wrong = duration_fn(body, NullHandling::PropagateNulls);
            let error = call(&wrong, vec![Some(encoded(&duration(0, 1, 0)))])
                .unwrap_err()
                .message;
            assert!(error.contains("InvalidReturnType"), "{error}");
        }
    }
}
