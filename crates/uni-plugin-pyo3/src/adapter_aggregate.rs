//! Aggregate function adapter — turns four Python callables
//! (`init` / `accumulate` / `merge` / `finalize`) into an
//! [`uni_plugin::traits::aggregate::AggregatePluginFn`] +
//! [`uni_plugin::traits::aggregate::PluginAccumulator`].
//!
//! Wire shape mirrors `RhaiAggregateFn` (proposal §15.4) — the
//! difference is the marshalling layer (PyArrow Array per column
//! instead of Rhai column userdata).
//!
//! # Cross-partition merge
//!
//! DataFusion partial aggregation calls `state()` on each partial
//! accumulator, ships the result across the partition boundary as
//! `ScalarValue`s, and replays via `merge_batch` on the final
//! accumulator. PyO3 plugins serialize their state as a **JSON
//! string** (a single-row `Utf8` `ScalarValue`) using Python's
//! standard `json` module — this carries Python primitives / dicts /
//! lists faithfully and avoids the unsafe-deserialize footprint of
//! `pickle`. A date, time or duration anywhere in it, for which JSON has
//! no form, becomes an object with the one key `__uni_temporal__`. The receiving accumulator's `merge_batch` calls
//! `json.loads` and then the user's `merge(a, b)` to fuse state.
//!
//! Design decision per `plans/magical-rolling-pinwheel.md` §design #4:
//! the user-supplied `merge` is the merge path — we don't try to
//! mechanically reconstruct state via pickle.

#![cfg(feature = "pyo3")]

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StringArray};
use arrow_schema::{DataType, Field};
use datafusion::scalar::ScalarValue;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyAnyMethods, PyCFunction, PyDict, PyTuple};
use smol_str::SmolStr;

use uni_common::value::TemporalValue;
use uni_plugin::convert::{Callee, CalleeKind, Slot};
use uni_plugin::errors::FnError;
use uni_plugin::traits::aggregate::{AggSignature, AggregatePluginFn, PluginAccumulator};
use uni_plugin::traits::scalar::ArgType;

use crate::adapter_scalar_helpers::{
    DeclaredType, TemporalSlots, argument_to_py, classify_pyerr, determinism_to_volatility,
    result_to_scalar,
};
use crate::runtime::PyPluginRuntime;
use crate::temporal::{temporal_from_py, temporal_to_py};
use crate::watchdog::{CHECK_ROWS, run_guest};

const STATE_FIELD_NAME: &str = "_py_state_json";

/// The one key of the JSON object that stands for a date, time or duration in
/// a serialized state.
const TEMPORAL_KEY: &str = "__uni_temporal__";

/// Aggregate plugin adapter dispatching to a Python aggregate spec
/// (four callables) held in [`PyPluginRuntime`].
#[derive(Debug)]
pub struct PyAggregateFn {
    runtime: Arc<PyPluginRuntime>,
    /// Local name of the aggregate (e.g., `"stats"`).
    local_name: SmolStr,
    signature: AggSignature,
    temporals: TemporalSlots,
}

impl PyAggregateFn {
    /// Construct an aggregate adapter.
    #[must_use]
    pub fn new(
        runtime: Arc<PyPluginRuntime>,
        local_name: impl Into<SmolStr>,
        signature: AggSignature,
    ) -> Self {
        Self {
            runtime,
            local_name: local_name.into(),
            signature,
            temporals: TemporalSlots::default(),
        }
    }

    /// Says which arguments, and whether the result, are dates, times or
    /// durations.
    pub(crate) fn with_temporals(mut self, temporals: TemporalSlots) -> Self {
        self.temporals = temporals;
        self
    }
}

impl AggregatePluginFn for PyAggregateFn {
    fn signature(&self) -> &AggSignature {
        &self.signature
    }

    fn create_accumulator(&self) -> Box<dyn PluginAccumulator> {
        Box::new(PyAccumulator::new(
            Arc::clone(&self.runtime),
            self.local_name.clone(),
            self.signature.clone(),
            self.temporals.clone(),
        ))
    }
}

/// Per-group accumulator backed by Python callables.
///
/// State is held as a `Py<PyAny>` resolved lazily via the user's
/// `init` callable on first use.
pub struct PyAccumulator {
    runtime: Arc<PyPluginRuntime>,
    local_name: SmolStr,
    signature: AggSignature,
    temporals: TemporalSlots,
    /// Lazily-initialized Python state object.
    state: Option<Py<PyAny>>,
}

impl std::fmt::Debug for PyAccumulator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PyAccumulator")
            .field("plugin_id", &self.runtime.plugin_id.as_str())
            .field("local_name", &self.local_name)
            .field("state_initialised", &self.state.is_some())
            .finish()
    }
}

impl PyAccumulator {
    fn new(
        runtime: Arc<PyPluginRuntime>,
        local_name: SmolStr,
        signature: AggSignature,
        temporals: TemporalSlots,
    ) -> Self {
        Self {
            runtime,
            local_name,
            signature,
            temporals,
            state: None,
        }
    }

    fn callable(&self, method: &str) -> Result<Py<PyAny>, FnError> {
        let key = format!("{}::{method}", self.local_name);
        self.runtime.get(&key).ok_or_else(|| {
            FnError::new(
                0x820,
                format!(
                    "python aggregate callable `{key}` not in runtime `{}`",
                    self.runtime.plugin_id.as_str()
                ),
            )
        })
    }

    fn ensure_state(&mut self, py: Python<'_>) -> Result<(), FnError> {
        if self.state.is_some() {
            return Ok(());
        }
        let init = self.callable("init")?;
        let bound = init.bind(py);
        let state = bound
            .call0()
            .map_err(|e| classify_pyerr(0x820, "aggregate ", self.local_name.as_str(), e))?
            .unbind();
        self.state = Some(state);
        Ok(())
    }
}

impl PluginAccumulator for PyAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<(), FnError> {
        let rows = values.first().map_or(0, |a| a.len());
        self.update_rows(values, rows)
    }

    /// Calls `accumulate(state, *args)` once per row; a zero-argument
    /// aggregate is called with the state alone, `rows` times.
    fn update_rows(&mut self, values: &[ArrayRef], rows: usize) -> Result<(), FnError> {
        if rows == 0 {
            return Ok(());
        }
        let arg_types: Vec<DeclaredType> = (0..values.len())
            .map(|i| self.temporals.arg(i, self.signature.args.get(i)))
            .collect::<Result<_, FnError>>()?;
        let accumulate = self.callable("accumulate")?;
        let local_name = self.local_name.clone();
        let callee = Callee::new(CalleeKind::Aggregate, local_name.as_str());

        let mut guest = self.runtime.limits.begin()?;
        run_guest(&mut guest, |py, guest| -> Result<(), FnError> {
            self.ensure_state(py)?;
            let mut state = self
                .state
                .as_ref()
                .expect("ensure_state initialises")
                .clone_ref(py);
            let bound = accumulate.bind(py);
            for row in 0..rows {
                if row.is_multiple_of(CHECK_ROWS) {
                    guest.check()?;
                }
                let mut args: Vec<Bound<'_, PyAny>> = Vec::with_capacity(values.len() + 1);
                args.push(state.bind(py).clone());
                for (i, arr) in values.iter().enumerate() {
                    if arr.is_null(row) {
                        // Aggregate sees `None` for nulls — user code
                        // decides how to handle.
                        args.push(py.None().into_bound(py));
                    } else {
                        args.push(argument_to_py(
                            py,
                            arr.as_ref(),
                            row,
                            &arg_types[i],
                            &callee,
                            Slot::Arg(i),
                        )?);
                    }
                }
                let tuple = PyTuple::new(py, args)
                    .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?;
                let result = bound
                    .call1(tuple)
                    .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?;
                state = result.unbind();
            }
            self.state = Some(state);
            Ok(())
        })
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<(), FnError> {
        if states.is_empty() {
            return Ok(());
        }
        let state_arr = states[0]
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                FnError::new(
                    0x822,
                    "PyO3 aggregate merge expects Utf8 state column".to_owned(),
                )
            })?;
        let merge = self.callable("merge")?;
        let local_name = self.local_name.clone();

        let mut guest = self.runtime.limits.begin()?;
        run_guest(&mut guest, |py, guest| -> Result<(), FnError> {
            self.ensure_state(py)?;
            let mut state = self
                .state
                .as_ref()
                .expect("ensure_state initialises")
                .clone_ref(py);
            let json_loads = py
                .import("json")
                .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?
                .getattr("loads")
                .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?;
            let hook = json_option(py, "object_hook", wrap_pyfunction!(temporal_from_json, py))
                .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?;
            let merge_bound = merge.bind(py);
            for i in 0..state_arr.len() {
                if i.is_multiple_of(CHECK_ROWS) {
                    guest.check()?;
                }
                if state_arr.is_null(i) {
                    continue;
                }
                let json_str = state_arr.value(i);
                let other = json_loads
                    .call((json_str,), Some(&hook))
                    .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?;
                let tuple = PyTuple::new(py, [state.bind(py).clone(), other])
                    .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?;
                let result = merge_bound
                    .call1(tuple)
                    .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?;
                state = result.unbind();
            }
            self.state = Some(state);
            Ok(())
        })
    }

    fn state(&self) -> Result<Vec<ScalarValue>, FnError> {
        let local_name = self.local_name.clone();
        let mut guest = self.runtime.limits.begin()?;
        run_guest(
            &mut guest,
            |py, guest| -> Result<Vec<ScalarValue>, FnError> {
                let state_obj = match &self.state {
                    Some(s) => s.clone_ref(py),
                    None => {
                        // Empty accumulator — emit a NULL state so the receiving
                        // `merge_batch` (which skips NULL entries) treats it as a
                        // genuine no-op. Emitting a non-null `"{}"` here would be
                        // `json.loads`'ed into `{}` and fed to the user's
                        // `merge(state, {})`, breaking dict-shaped states.
                        return Ok(vec![ScalarValue::Utf8(None)]);
                    }
                };
                let json_dumps = py
                    .import("json")
                    .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?
                    .getattr("dumps")
                    .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?;
                let default = json_option(py, "default", wrap_pyfunction!(temporal_to_json, py))
                    .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?;
                let s: String = json_dumps
                    .call((state_obj,), Some(&default))
                    .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?
                    .extract()
                    .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?;
                guest.add_output(s.len())?;
                Ok(vec![ScalarValue::Utf8(Some(s))])
            },
        )
    }

    fn evaluate(&self) -> Result<ScalarValue, FnError> {
        let finalize = self.callable("finalize")?;
        let local_name = self.local_name.clone();
        let returns = self.temporals.output(0, &self.signature.returns)?;
        let mut guest = self.runtime.limits.begin()?;
        run_guest(&mut guest, |py, guest| -> Result<ScalarValue, FnError> {
            let state_obj = match &self.state {
                Some(s) => s.clone_ref(py),
                None => {
                    return Ok(default_scalar_for_type(&returns.arrow()));
                }
            };
            let bound = finalize.bind(py);
            let result = bound
                .call1((state_obj,))
                .map_err(|e| classify_pyerr(0x820, "aggregate ", local_name.as_str(), e))?;
            let value = result_to_scalar(
                &result,
                &returns,
                &Callee::new(CalleeKind::Aggregate, local_name.as_str()),
                Slot::Result,
            )?;
            guest.add_output(value.size())?;
            Ok(value)
        })
    }

    fn size(&self) -> usize {
        // We don't have direct access to Python object size without
        // GIL acquisition + sys.getsizeof; return a conservative
        // constant. DataFusion uses this for memory-pressure
        // accounting, where any conservative value is acceptable.
        128
    }
}

/// The keyword argument `name` of a function of Python's `json` module.
fn json_option<'py>(
    py: Python<'py>,
    name: &str,
    function: PyResult<Bound<'py, PyCFunction>>,
) -> PyResult<Bound<'py, PyDict>> {
    let options = PyDict::new(py);
    options.set_item(name, function?)?;
    Ok(options)
}

/// What `json.dumps` writes for an object JSON has no form for.
#[pyfunction]
fn temporal_to_json<'py>(object: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyDict>> {
    let py = object.py();
    let Some(value) = temporal_from_py(object)? else {
        return Err(PyTypeError::new_err(format!(
            "Object of type {} is not JSON serializable; the state of an aggregate holds what \
             JSON has, and dates, times and durations",
            object.get_type().name()?
        )));
    };
    let text = serde_json::to_string(&value).map_err(|e| PyValueError::new_err(e.to_string()))?;
    let written = PyDict::new(py);
    written.set_item(TEMPORAL_KEY, text)?;
    Ok(written)
}

/// The inverse of [`temporal_to_json`]; any other object is left as it is.
#[pyfunction]
fn temporal_from_json<'py>(object: &Bound<'py, PyDict>) -> PyResult<Bound<'py, PyAny>> {
    let written = match object.get_item(TEMPORAL_KEY)? {
        Some(text) if object.len() == 1 => text,
        _ => return Ok(object.clone().into_any()),
    };
    let text: String = written.extract()?;
    let value: TemporalValue =
        serde_json::from_str(&text).map_err(|e| PyValueError::new_err(e.to_string()))?;
    temporal_to_py(object.py(), &value)
}

/// Build an `AggSignature` from declared arg type names + return type
/// name. The state schema is a single Utf8 column (`STATE_FIELD_NAME`)
/// carrying JSON-serialized state.
///
/// # Errors
///
/// Returns [`FnError`] when a type name is not recognised.
pub fn build_py_agg_signature(
    args: &[SmolStr],
    returns: &SmolStr,
    determinism: &str,
    null_handling: uni_plugin::traits::scalar::NullHandling,
) -> Result<AggSignature, FnError> {
    let arg_types: Vec<ArgType> = args
        .iter()
        .map(|t| type_name_to_argtype(t.as_str()))
        .collect::<Result<_, FnError>>()?;
    let returns_type = type_name_to_argtype(returns.as_str())?;
    let state_fields = vec![Field::new(STATE_FIELD_NAME, DataType::Utf8, true)];
    let volatility = determinism_to_volatility(determinism)?;
    Ok(AggSignature {
        args: arg_types,
        returns: returns_type,
        state_fields,
        volatility,
        supports_partial: true,
        null_handling,
    })
}

fn type_name_to_argtype(name: &str) -> Result<ArgType, FnError> {
    let declared = DeclaredType::from_name(name).ok_or_else(|| {
        let normalized = name.trim().to_ascii_lowercase();
        FnError::new(0x80, format!("unknown aggregate type `{normalized}`"))
    })?;
    Ok(declared.arg_type())
}

fn default_scalar_for_type(dt: &DataType) -> ScalarValue {
    match dt {
        DataType::Float64 => ScalarValue::Float64(None),
        DataType::Int64 => ScalarValue::Int64(None),
        DataType::Utf8 => ScalarValue::Utf8(None),
        DataType::Boolean => ScalarValue::Boolean(None),
        DataType::LargeBinary => ScalarValue::LargeBinary(None),
        _ => ScalarValue::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Float64Array;
    use std::ffi::CString;
    use uni_plugin::PluginId;

    fn ensure_python() -> bool {
        Python::initialize();
        true
    }

    /// Helper that loads a Python aggregate spec and inserts the four
    /// callables under `name::init` / `name::accumulate` / `name::merge`
    /// / `name::finalize` keys into a fresh runtime.
    fn runtime_with_agg(spec_src: &str) -> Arc<PyPluginRuntime> {
        let rt = PyPluginRuntime::new(PluginId::new("ai.test.agg"));
        Python::attach(|py| {
            let code = CString::new(spec_src).unwrap();
            let module = pyo3::types::PyModule::from_code(
                py,
                code.as_c_str(),
                CString::new("agg_module.py").unwrap().as_c_str(),
                CString::new("agg_module").unwrap().as_c_str(),
            )
            .expect("module compiles");
            for method in ["init", "accumulate", "merge", "finalize"] {
                let f = module.getattr(method).unwrap().unbind();
                rt.insert(format!("sum_floats::{method}"), f);
            }
        });
        rt
    }

    #[test]
    fn agg_sum_single_partition() {
        if !ensure_python() {
            return;
        }
        let rt = runtime_with_agg(
            r#"
def init():
    return {"sum": 0.0, "n": 0}

def accumulate(state, x):
    if x is None:
        return state
    state["sum"] += float(x)
    state["n"] += 1
    return state

def merge(a, b):
    return {"sum": a["sum"] + b["sum"], "n": a["n"] + b["n"]}

def finalize(state):
    return state["sum"]
"#,
        );
        let sig = build_py_agg_signature(
            &[SmolStr::new("float")],
            &SmolStr::new("float"),
            "pure",
            uni_plugin::traits::scalar::NullHandling::UserHandled,
        )
        .expect("sig");
        let agg = PyAggregateFn::new(Arc::clone(&rt), "sum_floats", sig);
        let mut acc = agg.create_accumulator();
        let batch: ArrayRef = Arc::new(Float64Array::from(vec![1.0_f64, 2.0, 3.0, 4.5]));
        acc.update_batch(&[batch]).expect("update");
        let result = acc.evaluate().expect("evaluate");
        match result {
            ScalarValue::Float64(Some(v)) => assert!((v - 10.5).abs() < 1e-12),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn agg_sum_two_partitions_matches() {
        if !ensure_python() {
            return;
        }
        let rt = runtime_with_agg(
            r#"
def init():
    return {"sum": 0.0, "n": 0}

def accumulate(state, x):
    if x is None:
        return state
    state["sum"] += float(x)
    state["n"] += 1
    return state

def merge(a, b):
    return {"sum": a["sum"] + b["sum"], "n": a["n"] + b["n"]}

def finalize(state):
    return state["sum"]
"#,
        );
        let sig = build_py_agg_signature(
            &[SmolStr::new("float")],
            &SmolStr::new("float"),
            "pure",
            uni_plugin::traits::scalar::NullHandling::UserHandled,
        )
        .expect("sig");
        let agg = PyAggregateFn::new(Arc::clone(&rt), "sum_floats", sig);

        // Partition A: [1, 2, 3]
        let mut acc_a = agg.create_accumulator();
        let batch_a: ArrayRef = Arc::new(Float64Array::from(vec![1.0_f64, 2.0, 3.0]));
        acc_a.update_batch(&[batch_a]).expect("update a");
        let state_a = acc_a.state().expect("state a");

        // Partition B: [10, 20]
        let mut acc_b = agg.create_accumulator();
        let batch_b: ArrayRef = Arc::new(Float64Array::from(vec![10.0_f64, 20.0]));
        acc_b.update_batch(&[batch_b]).expect("update b");
        let state_b = acc_b.state().expect("state b");

        // Final aggregator merges partial states.
        let mut acc_final = agg.create_accumulator();
        let state_strs: Vec<Option<String>> = vec![state_a, state_b]
            .into_iter()
            .map(|v| match &v[0] {
                ScalarValue::Utf8(s) => s.clone(),
                _ => panic!("expected Utf8 state"),
            })
            .collect();
        let merge_arr: ArrayRef = Arc::new(StringArray::from(state_strs));
        acc_final.merge_batch(&[merge_arr]).expect("merge");
        let result = acc_final.evaluate().expect("evaluate");
        match result {
            ScalarValue::Float64(Some(v)) => assert!((v - 36.0).abs() < 1e-12, "got {v}"),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn agg_state_roundtrips_through_json() {
        if !ensure_python() {
            return;
        }
        let rt = runtime_with_agg(
            r#"
def init():
    return {"sum": 0.0, "n": 0, "items": []}

def accumulate(state, x):
    if x is None: return state
    state["sum"] += float(x); state["n"] += 1; state["items"].append(float(x))
    return state

def merge(a, b):
    return {"sum": a["sum"]+b["sum"], "n": a["n"]+b["n"],
            "items": a["items"]+b["items"]}

def finalize(state):
    return state["sum"]
"#,
        );
        let sig = build_py_agg_signature(
            &[SmolStr::new("float")],
            &SmolStr::new("float"),
            "pure",
            uni_plugin::traits::scalar::NullHandling::UserHandled,
        )
        .expect("sig");
        let agg = PyAggregateFn::new(Arc::clone(&rt), "sum_floats", sig);
        let mut acc = agg.create_accumulator();
        let batch: ArrayRef = Arc::new(Float64Array::from(vec![1.0_f64, 2.0]));
        acc.update_batch(&[batch]).expect("update");
        let s = acc.state().expect("state");
        match &s[0] {
            ScalarValue::Utf8(Some(json)) => {
                assert!(json.contains("\"sum\":"));
                assert!(json.contains("3.0") || json.contains("3"));
                assert!(json.contains("\"items\":"));
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn agg_empty_evaluate_returns_null() {
        if !ensure_python() {
            return;
        }
        let rt = runtime_with_agg(
            r#"
def init():
    return 0.0
def accumulate(state, x):
    return state + (0.0 if x is None else float(x))
def merge(a, b):
    return a + b
def finalize(state):
    return state
"#,
        );
        let sig = build_py_agg_signature(
            &[SmolStr::new("float")],
            &SmolStr::new("float"),
            "pure",
            uni_plugin::traits::scalar::NullHandling::UserHandled,
        )
        .expect("sig");
        let agg = PyAggregateFn::new(Arc::clone(&rt), "sum_floats", sig);
        let acc = agg.create_accumulator();
        // No update_batch — empty accumulator.
        let result = acc.evaluate().expect("evaluate");
        assert!(matches!(result, ScalarValue::Float64(None)));
    }

    /// The state of a partial aggregate crosses partitions as JSON, which has
    /// no form for a duration.
    #[test]
    fn a_duration_in_the_state_crosses_partitions() {
        let _types = crate::test_types::installed();
        let rt = runtime_with_agg(
            r#"
def init():
    return {"longest": None, "names": ["a"]}

def accumulate(state, x):
    if state["longest"] is None or x > state["longest"]:
        state["longest"] = x
    return state

def merge(a, b):
    return a if b["longest"] is None else accumulate(a, b["longest"])

def finalize(state):
    return state["longest"]
"#,
        );
        let name = SmolStr::new("duration");
        let declared = DeclaredType::from_name(&name).unwrap();
        let sig = build_py_agg_signature(
            std::slice::from_ref(&name),
            &name,
            "pure",
            uni_plugin::traits::scalar::NullHandling::PropagateNulls,
        )
        .unwrap();
        let types = std::slice::from_ref(&declared);
        let agg = PyAggregateFn::new(rt, "sum_floats", sig)
            .with_temporals(TemporalSlots::of(types, types));
        let encoded = |nanos: i64| {
            uni_common::cypher_value_codec::encode(&uni_common::Value::Temporal(
                TemporalValue::Duration {
                    months: 0,
                    days: 0,
                    nanos,
                },
            ))
        };
        // 24 hours and a nanosecond, which is no plain `timedelta`.
        let longest = encoded(86_400_000_000_001);

        let partial = |cells: Vec<Vec<u8>>| {
            let mut acc = agg.create_accumulator();
            let column: ArrayRef = Arc::new(arrow_array::LargeBinaryArray::from_iter_values(cells));
            acc.update_batch(&[column]).unwrap();
            acc.state().unwrap().remove(0)
        };
        let states = [partial(vec![encoded(5)]), partial(vec![longest.clone()])];
        let states = ScalarValue::iter_to_array(states).unwrap();
        let mut last = agg.create_accumulator();
        last.merge_batch(&[states]).unwrap();
        assert_eq!(
            last.evaluate().unwrap(),
            ScalarValue::LargeBinary(Some(longest))
        );
        assert_eq!(
            agg.create_accumulator().evaluate().unwrap(),
            ScalarValue::LargeBinary(None)
        );
    }

    /// What a date, time or duration is written as counts as output, in the
    /// state as in the result.
    #[test]
    fn a_duration_counts_as_output() {
        use uni_common::UniError;
        use uni_plugin::limits::{GuestLimits, GuestRuntime};
        use uni_plugin::{Capability, CapabilitySet};

        let _types = crate::test_types::installed();
        let made = runtime_with_agg(
            r#"
def init():
    return None

def accumulate(state, x):
    return x

def merge(a, b):
    return b

def finalize(state):
    return state
"#,
        );
        let limits = GuestLimits::resolve(
            GuestRuntime::Python,
            "ai.test.agg",
            &CapabilitySet::from_iter_of([Capability::MaxOutputBytes(4)]),
            &uni_common::PluginLimits::default(),
            &CapabilitySet::new(),
        )
        .unwrap();
        let rt = PyPluginRuntime::with_limits(PluginId::new("ai.test.agg"), limits);
        for name in made.names() {
            rt.insert(name.clone(), made.get(&name).unwrap());
        }
        let name = SmolStr::new("duration");
        let declared = DeclaredType::from_name(&name).unwrap();
        let types = std::slice::from_ref(&declared);
        let sig = build_py_agg_signature(
            std::slice::from_ref(&name),
            &name,
            "pure",
            uni_plugin::traits::scalar::NullHandling::PropagateNulls,
        )
        .unwrap();
        let mut acc = PyAggregateFn::new(rt, "sum_floats", sig)
            .with_temporals(TemporalSlots::of(types, types))
            .create_accumulator();
        let day = uni_common::Value::Temporal(TemporalValue::Duration {
            months: 0,
            days: 1,
            nanos: 0,
        });
        let column = arrow_array::LargeBinaryArray::from_iter_values([
            uni_common::cypher_value_codec::encode(&day),
        ]);
        acc.update_batch(&[Arc::new(column)]).unwrap();
        for over in [acc.state().unwrap_err(), acc.evaluate().unwrap_err()] {
            assert!(
                matches!(
                    UniError::recover(&over),
                    Some(UniError::PluginLimitExceeded { .. })
                ),
                "{over}"
            );
        }
    }
}
