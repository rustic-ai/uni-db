// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Conversion utilities between Python objects and Rust/Uni types.

use ::uni_db::Value;
use pyo3::IntoPyObjectExt;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use std::collections::HashMap;
use uni_common::value::TemporalValue;

use crate::types::{PyEdge, PyNode, PyPath};

/// Split a nanos-since-midnight count into `(hour, minute, second, microsecond)`.
///
/// Shared by the `LocalTime` and `Time` temporal arms, which differ only in
/// whether they attach a timezone.
fn split_time_of_day(nanos_since_midnight: i64) -> (i64, i64, i64, i64) {
    let total_micros = nanos_since_midnight / 1_000;
    let hour = total_micros / 3_600_000_000;
    let minute = (total_micros % 3_600_000_000) / 60_000_000;
    let second = (total_micros % 60_000_000) / 1_000_000;
    let microsecond = total_micros % 1_000_000;
    (hour, minute, second, microsecond)
}

/// Wall-clock nanoseconds since the Unix epoch for a Python date/datetime.
///
/// Treats the object's naive calendar and clock components as if they were UTC,
/// using exact integer arithmetic. This matches the Uni core's
/// `LocalDateTime.nanos_since_epoch` semantics (wall-clock-as-if-UTC) and avoids
/// both the local-timezone shift and the f64 precision loss of `.timestamp()`.
///
/// # Errors
///
/// Returns an error if any component attribute cannot be read from `dt`, and
/// an `OverflowError` for a datetime outside the range a 64-bit nanosecond
/// count holds (1677-09-21 to 2262-04-11). Unchecked, the year 2300 wrapped
/// around to 1715.
fn wall_clock_nanos_since_epoch(dt: &Bound<'_, PyAny>) -> PyResult<i64> {
    let ordinal: i64 = dt.call_method0("toordinal")?.extract()?;
    let epoch_ordinal: i64 = 719163; // date(1970, 1, 1).toordinal()
    let days = ordinal - epoch_ordinal;
    let hour: i64 = dt.getattr("hour")?.extract()?;
    let minute: i64 = dt.getattr("minute")?.extract()?;
    let second: i64 = dt.getattr("second")?.extract()?;
    let microsecond: i64 = dt.getattr("microsecond")?.extract()?;
    let time_of_day = hour * 3_600_000_000_000
        + minute * 60_000_000_000
        + second * 1_000_000_000
        + microsecond * 1_000;
    // Through i128: at the lower bound the day's start is out of range while
    // the datetime itself is not.
    i64::try_from(i128::from(days) * 86_400_000_000_000 + i128::from(time_of_day))
        .map_err(|_| datetime_out_of_range(dt))
}

/// The refusal of a datetime no nanosecond timestamp can hold.
fn datetime_out_of_range(dt: &Bound<'_, PyAny>) -> PyErr {
    pyo3::exceptions::PyOverflowError::new_err(format!(
        "datetime {dt} is outside the supported range \
         (1677-09-21T00:12:43.145225 to 2262-04-11T23:47:16.854775 UTC)"
    ))
}

/// The UTC offset of an aware `datetime` or `time`, in whole seconds.
///
/// # Errors
///
/// A `ValueError` for an offset with a fraction of a second, which the engine
/// cannot hold; truncating it moved the instant.
fn utc_offset_seconds(value: &Bound<'_, PyAny>) -> PyResult<i32> {
    // `datetime.time.utcoffset()` takes NO arguments, unlike `tzinfo`'s.
    let offset = value.call_method0("utcoffset")?;
    if offset.is_none() {
        return Err(pyo3::exceptions::PyValueError::new_err(format!(
            "the time zone of {value} has no fixed UTC offset; give a datetime, \
             or a time with a fixed-offset zone"
        )));
    }
    let seconds = offset.call_method0("total_seconds")?.extract::<f64>()?;
    if seconds.fract() != 0.0 {
        return Err(pyo3::exceptions::PyValueError::new_err(format!(
            "the UTC offset of {value} is not a whole number of seconds"
        )));
    }
    // An offset is strictly between -24 h and 24 h.
    Ok(seconds as i32)
}

/// A Python number as the engine's `Int` or `Float`, or `None` for an object
/// that is not a number.
///
/// Shared by the value and the JSON conversion, so a number is accepted or
/// refused the same way as a parameter and as an option.
///
/// # Errors
///
/// An `OverflowError` for an integer beyond 64 bits, and a `ValueError` for a
/// number (a `Decimal`, a `Fraction`) with no exact 64-bit float. Both used to
/// be rounded without a word: `2**63 + 1` was stored as `9.223372036854775808e18`.
fn number_from_py(obj: &Bound<'_, PyAny>) -> PyResult<Option<Value>> {
    use pyo3::exceptions::{PyOverflowError, PyValueError};

    let py = obj.py();
    match obj.extract::<i64>() {
        Ok(i) => return Ok(Some(Value::Int(i))),
        Err(e) if e.is_instance_of::<PyOverflowError>(py) => {
            return Err(PyOverflowError::new_err(format!(
                "integer {obj} is outside the 64-bit range \
                 (-9223372036854775808 to 9223372036854775807); \
                 pass a str or a float to store it as one"
            )));
        }
        Err(_) => {}
    }
    let float = match obj.extract::<f64>() {
        Ok(f) => f,
        Err(e)
            if e.is_instance_of::<PyOverflowError>(py) || e.is_instance_of::<PyValueError>(py) =>
        {
            return Err(e);
        }
        Err(_) => return Ok(None),
    };
    // A Python float is the value itself. Anything else converted through
    // `__float__`, which rounds; Python compares both sides exactly.
    if !obj.is_instance_of::<pyo3::types::PyFloat>() && !float.is_nan() && !obj.eq(float)? {
        return Err(PyValueError::new_err(format!(
            "{} {obj} has no exact 64-bit float; pass float(x) to round it, \
             or str(x) to keep every digit",
            obj.get_type().name()?
        )));
    }
    Ok(Some(Value::Float(float)))
}

/// Build a Python `datetime.timezone` with the given UTC offset in seconds.
fn fixed_timezone<'py>(
    py: Python<'py>,
    datetime_module: &Bound<'py, PyModule>,
    offset_seconds: i32,
) -> PyResult<Bound<'py, PyAny>> {
    let tz_class = datetime_module.getattr("timezone")?;
    let td_class = datetime_module.getattr("timedelta")?;
    let td = td_class.call1(pyo3::types::PyTuple::new(
        py,
        &[
            0i32.into_pyobject(py)?.into_any(),
            offset_seconds.into_pyobject(py)?.into_any(),
        ],
    )?)?;
    tz_class.call1((td,))
}

/// Convert a Rust `Node` to a Python `Node` object.
pub fn node_to_py(py: Python, n: &::uni_db::Node) -> PyResult<Py<PyNode>> {
    let mut properties = HashMap::new();
    for (k, v) in &n.properties {
        properties.insert(k.clone(), value_to_py(py, v)?);
    }
    Py::new(
        py,
        PyNode {
            id: n.vid.as_u64(),
            labels: n.labels.clone(),
            properties,
        },
    )
}

/// Convert a Rust `Edge` to a Python `Edge` object.
pub fn edge_to_py(py: Python, e: &::uni_db::Edge) -> PyResult<Py<PyEdge>> {
    let mut properties = HashMap::new();
    for (k, v) in &e.properties {
        properties.insert(k.clone(), value_to_py(py, v)?);
    }
    Py::new(
        py,
        PyEdge {
            id: e.eid.as_u64(),
            type_name: e.edge_type.clone(),
            start_id: e.src.as_u64(),
            end_id: e.dst.as_u64(),
            properties,
        },
    )
}

/// Convert a Uni Value to a Python object.
pub fn value_to_py(py: Python, value: &Value) -> PyResult<Py<PyAny>> {
    match value {
        Value::Null => Ok(py.None()),
        Value::Bool(b) => Ok(b.into_py_any(py)?),
        Value::Int(i) => Ok(i.into_py_any(py)?),
        Value::Float(f) => Ok(f.into_py_any(py)?),
        Value::String(s) => Ok(s.into_py_any(py)?),
        Value::Bytes(b) => Ok(PyBytes::new(py, b).into()),
        Value::List(l) => {
            let list = PyList::empty(py);
            for item in l {
                list.append(value_to_py(py, item)?)?;
            }
            Ok(list.into())
        }
        Value::Map(m) => {
            let dict = PyDict::new(py);
            for (k, v) in m {
                dict.set_item(k, value_to_py(py, v)?)?;
            }
            Ok(dict.into())
        }
        Value::Vector(v) => Ok(v.clone().into_py_any(py)?),
        Value::Node(n) => Ok(node_to_py(py, n)?.into_any()),
        Value::Edge(e) => Ok(edge_to_py(py, e)?.into_any()),
        Value::Path(p) => {
            let nodes: Vec<Py<PyNode>> = p
                .nodes()
                .iter()
                .map(|n| node_to_py(py, n))
                .collect::<PyResult<_>>()?;
            let edges: Vec<Py<PyEdge>> = p
                .edges()
                .iter()
                .map(|e| edge_to_py(py, e))
                .collect::<PyResult<_>>()?;
            Ok(Py::new(py, PyPath { nodes, edges })?.into_any())
        }
        Value::Temporal(tv) => {
            let datetime_module = py.import("datetime")?;
            match tv {
                TemporalValue::Date { days_since_epoch } => {
                    let date_class = datetime_module.getattr("date")?;
                    let epoch_ordinal: i64 = 719163; // date(1970,1,1).toordinal()
                    let result = date_class
                        .call_method1("fromordinal", (epoch_ordinal + *days_since_epoch as i64,))?;
                    Ok(result.into_py_any(py)?)
                }
                TemporalValue::LocalTime {
                    nanos_since_midnight,
                } => {
                    let (hour, minute, second, microsecond) =
                        split_time_of_day(*nanos_since_midnight);
                    let time_class = datetime_module.getattr("time")?;
                    let result = time_class.call1((hour, minute, second, microsecond))?;
                    Ok(result.into_py_any(py)?)
                }
                TemporalValue::Time {
                    nanos_since_midnight,
                    offset_seconds,
                } => {
                    let (hour, minute, second, microsecond) =
                        split_time_of_day(*nanos_since_midnight);
                    let tz = fixed_timezone(py, &datetime_module, *offset_seconds)?;
                    let time_class = datetime_module.getattr("time")?;
                    let result = time_class.call1((hour, minute, second, microsecond, tz))?;
                    Ok(result.into_py_any(py)?)
                }
                TemporalValue::LocalDateTime { nanos_since_epoch } => {
                    // Wall-clock-as-UTC: rebuild the naive datetime with exact
                    // integer arithmetic (`epoch + timedelta(microseconds=..)`),
                    // never `fromtimestamp`, which applies the host's local
                    // timezone and loses precision through f64 scaling.
                    let total_micros = nanos_since_epoch.div_euclid(1_000);
                    let dt_class = datetime_module.getattr("datetime")?;
                    let td_class = datetime_module.getattr("timedelta")?;
                    let epoch = dt_class.call1((1970, 1, 1))?;
                    let delta = td_class.call1((0i64, 0i64, total_micros))?;
                    let result = epoch.call_method1("__add__", (delta,))?;
                    Ok(result.into_py_any(py)?)
                }
                TemporalValue::DateTime {
                    nanos_since_epoch,
                    offset_seconds,
                    ..
                } => {
                    // True UTC instant: build the aware UTC datetime from the
                    // exact microsecond offset, then convert into the stored
                    // fixed offset for local rendering. Integer arithmetic only.
                    let total_micros = nanos_since_epoch.div_euclid(1_000);
                    let tz = fixed_timezone(py, &datetime_module, *offset_seconds)?;
                    let dt_class = datetime_module.getattr("datetime")?;
                    let td_class = datetime_module.getattr("timedelta")?;
                    let utc_tz = datetime_module.getattr("timezone")?.getattr("utc")?;
                    let epoch_utc = dt_class.call1((1970, 1, 1, 0, 0, 0, 0, utc_tz))?;
                    let delta = td_class.call1((0i64, 0i64, total_micros))?;
                    let instant_utc = epoch_utc.call_method1("__add__", (delta,))?;
                    let result = instant_utc.call_method1("astimezone", (tz,))?;
                    Ok(result.into_py_any(py)?)
                }
                TemporalValue::Duration {
                    months,
                    days,
                    nanos,
                } => {
                    let total_days = months * 30 + days;
                    let total_secs = nanos / 1_000_000_000;
                    let remaining_micros = (nanos % 1_000_000_000) / 1_000;
                    let td_class = datetime_module.getattr("timedelta")?;
                    let result = td_class.call1((total_days, total_secs, remaining_micros))?;
                    Ok(result.into_py_any(py)?)
                }
                TemporalValue::Btic { lo, hi, meta } => {
                    let btic = uni_common::uni_btic::Btic::new(*lo, *hi, *meta).map_err(|e| {
                        pyo3::exceptions::PyValueError::new_err(format!("invalid BTIC: {e}"))
                    })?;
                    Ok(Py::new(py, crate::btic::PyBtic { inner: btic })?.into_any())
                }
            }
        }
        // Learned-sparse vector → `SparseVector` (without this arm it would fall
        // through to `py.None()`, silently dropping any returned sparse property).
        Value::SparseVector { indices, values } => {
            let inner =
                uni_common::uni_sparse_vector::SparseVector::new(indices.clone(), values.clone())
                    .map_err(|e| {
                    pyo3::exceptions::PyValueError::new_err(format!(
                        "invalid stored sparse vector: {e}"
                    ))
                })?;
            Ok(Py::new(py, crate::sparse::PySparseVector { inner })?.into_any())
        }
        // Binary vector → Python list of lane ints (`0..=255`). Without this arm it
        // would fall through to `py.None()`, silently dropping the property.
        Value::BinaryVector(bytes) => {
            let lanes: Vec<i64> = bytes.iter().map(|&b| i64::from(b)).collect();
            Ok(lanes.into_py_any(py)?)
        }
        // `uni_common::Value` is `#[non_exhaustive]` and this is a different
        // crate, so the wildcard is mandatory — rustc can never warn here. It
        // used to return `py.None()`, which is how the `SparseVector` and
        // `BinaryVector` arms above came to exist: each was added only after a
        // release had already shipped silently dropping that property. Failing
        // loudly converts the next such variant from lost data into a visible
        // error at the boundary.
        other => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "uni_db: no Python conversion for Value variant {}; this is a \
             uni-db bug — the binding needs an arm for it",
            truncated_variant_debug(other)
        ))),
    }
}

/// Render a `Value` for an error message without pasting a whole vector into it.
fn truncated_variant_debug(value: &Value) -> String {
    const MAX: usize = 120;
    let rendered = format!("{value:?}");
    if rendered.len() <= MAX {
        return rendered;
    }
    let mut cut = MAX;
    while cut > 0 && !rendered.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}… ({} bytes total)", &rendered[..cut], rendered.len())
}

/// A list or dict being converted, and those it is inside.
///
/// Python nests without a limit and a container can hold itself, while the
/// conversion recurses on the native stack, which cannot be recovered once it
/// overflows.
struct Container<'a, 'py> {
    object: &'a Bound<'py, PyAny>,
    outer: Option<&'a Container<'a, 'py>>,
    depth: usize,
}

impl<'a, 'py> Container<'a, 'py> {
    /// Enters `object`, an element of `outer`.
    ///
    /// # Errors
    ///
    /// A `UniInvalidArgumentError` for a container that holds itself, or one
    /// nested deeper than a value may be.
    fn enter(
        object: &'a Bound<'py, PyAny>,
        outer: Option<&'a Container<'a, 'py>>,
    ) -> PyResult<Self> {
        let refused =
            |message: String| Err(crate::exceptions::UniInvalidArgumentError::new_err(message));
        let depth = outer.map_or(1, |o| o.depth + 1);
        if std::iter::successors(outer, |o| o.outer).any(|o| o.object.is(object)) {
            return refused(format!(
                "a {} that contains itself is not a value",
                object.get_type().name()?
            ));
        }
        if depth > uni_common::MAX_VALUE_DEPTH {
            return refused(uni_common::value_too_deep().to_string());
        }
        Ok(Self {
            object,
            outer,
            depth,
        })
    }
}

/// Convert a Python object to a serde_json::Value.
///
/// # Errors
///
/// A `TypeError` for a type with no counterpart, and a
/// `UniInvalidArgumentError` for one that nests deeper than a value may, or holds itself.
pub fn py_object_to_json(py: Python, obj: &Py<PyAny>) -> PyResult<serde_json::Value> {
    py_object_to_json_inside(py, obj, None)
}

/// [`py_object_to_json`] for an element of `outer`.
fn py_object_to_json_inside(
    py: Python,
    obj: &Py<PyAny>,
    outer: Option<&Container<'_, '_>>,
) -> PyResult<serde_json::Value> {
    if obj.is_none(py) {
        return Ok(serde_json::Value::Null);
    }

    if let Ok(b) = obj.extract::<bool>(py) {
        return Ok(serde_json::Value::Bool(b));
    }
    match number_from_py(obj.bind(py))? {
        Some(Value::Int(i)) => return Ok(serde_json::json!(i)),
        Some(Value::Float(f)) => return Ok(serde_json::json!(f)),
        _ => {}
    }
    if let Ok(s) = obj.extract::<String>(py) {
        return Ok(serde_json::Value::String(s));
    }

    let bound = obj.bind(py);
    if let Ok(l) = bound.cast::<PyList>() {
        let this = Container::enter(bound, outer)?;
        let mut vec = Vec::new();
        for item in l {
            vec.push(py_object_to_json_inside(py, &item.into(), Some(&this))?);
        }
        return Ok(serde_json::Value::Array(vec));
    }

    if let Ok(d) = bound.cast::<PyDict>() {
        let this = Container::enter(bound, outer)?;
        let mut map = serde_json::Map::new();
        for (k, v) in d {
            let key = k.extract::<String>()?;
            let val = py_object_to_json_inside(py, &v.into(), Some(&this))?;
            map.insert(key, val);
        }
        return Ok(serde_json::Value::Object(map));
    }

    // Unrecognized Python types must NOT be silently coerced to JSON `null`
    // (that would drop the caller's data without warning). Raise `TypeError`.
    let type_name = bound.get_type().name()?;
    Err(pyo3::exceptions::PyTypeError::new_err(format!(
        "cannot convert Python object of type '{type_name}' to JSON"
    )))
}

/// Convert a serde_json::Value to a Python object.
pub fn json_value_to_py(py: Python, val: &serde_json::Value) -> PyResult<Py<PyAny>> {
    match val {
        serde_json::Value::Null => Ok(py.None()),
        serde_json::Value::Bool(b) => Ok(b.into_pyobject(py)?.to_owned().into_any().unbind()),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i.into_pyobject(py).unwrap().into_any().unbind())
            } else if let Some(f) = n.as_f64() {
                Ok(f.into_pyobject(py).unwrap().into_any().unbind())
            } else {
                Ok(py.None())
            }
        }
        serde_json::Value::String(s) => Ok(s.into_pyobject(py).unwrap().into_any().unbind()),
        serde_json::Value::Array(arr) => {
            let list = PyList::empty(py);
            for item in arr {
                list.append(json_value_to_py(py, item)?)?;
            }
            Ok(list.into())
        }
        serde_json::Value::Object(obj) => {
            let dict = PyDict::new(py);
            for (k, v) in obj {
                dict.set_item(k, json_value_to_py(py, v)?)?;
            }
            Ok(dict.into())
        }
    }
}

/// Convert a Python object to a Uni Value.
///
/// # Errors
///
/// A `TypeError` for a type with no counterpart; an `OverflowError` for an
/// integer beyond 64 bits or a datetime outside the nanosecond range; a
/// `ValueError` for a number or a UTC offset the engine cannot hold exactly.
/// A value is refused, never rounded or wrapped. A `UniInvalidArgumentError`
/// for one that nests deeper than a value may, or holds itself.
pub fn py_object_to_value(py: Python, obj: &Py<PyAny>) -> PyResult<Value> {
    py_object_to_value_inside(py, obj, None)
}

/// [`py_object_to_value`] for an element of `outer`.
fn py_object_to_value_inside(
    py: Python,
    obj: &Py<PyAny>,
    outer: Option<&Container<'_, '_>>,
) -> PyResult<Value> {
    if obj.is_none(py) {
        return Ok(Value::Null);
    }

    let bound = obj.bind(py);

    // Check for datetime types FIRST (before int/float extraction)
    // datetime is a subclass of date, so check datetime first
    let datetime_module = py.import("datetime")?;
    let datetime_class = datetime_module.getattr("datetime")?;
    let date_class = datetime_module.getattr("date")?;
    let time_class = datetime_module.getattr("time")?;

    if bound.is_instance(&datetime_class)? {
        // Wall-clock nanoseconds from the calendar/clock components, computed
        // with exact integer arithmetic (never Python's local-timezone-dependent
        // `.timestamp()`, which both shifts naive values by the host offset and
        // loses microsecond precision through f64 scaling at modern epochs).
        let wall_nanos = wall_clock_nanos_since_epoch(bound)?;
        let tzinfo = bound.getattr("tzinfo")?;
        if tzinfo.is_none() {
            // Naive: the wall-clock reading is stored as-if-UTC, matching the
            // core's `LocalDateTime.nanos_since_epoch` semantics.
            return Ok(Value::Temporal(TemporalValue::LocalDateTime {
                nanos_since_epoch: wall_nanos,
            }));
        } else {
            // Aware: `DateTime.nanos_since_epoch` is the true UTC instant, i.e.
            // the local wall-clock minus the UTC offset.
            let offset_seconds = utc_offset_seconds(bound)?;
            let tz_name: Option<String> =
                bound.call_method0("tzname")?.extract::<Option<String>>()?;
            let instant_nanos = wall_nanos
                .checked_sub(i64::from(offset_seconds) * 1_000_000_000)
                .ok_or_else(|| datetime_out_of_range(bound))?;
            return Ok(Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: instant_nanos,
                offset_seconds,
                timezone_name: tz_name,
            }));
        }
    }

    if bound.is_instance(&date_class)? {
        // Convert to days since epoch using Python's own toordinal
        let ordinal: i64 = bound.call_method0("toordinal")?.extract()?;
        let epoch_ordinal: i64 = 719163; // date(1970,1,1).toordinal()
        let days = (ordinal - epoch_ordinal) as i32;
        return Ok(Value::Temporal(TemporalValue::Date {
            days_since_epoch: days,
        }));
    }

    if bound.is_instance(&time_class)? {
        let hour: i64 = bound.getattr("hour")?.extract()?;
        let minute: i64 = bound.getattr("minute")?.extract()?;
        let second: i64 = bound.getattr("second")?.extract()?;
        let microsecond: i64 = bound.getattr("microsecond")?.extract()?;
        let nanos = hour * 3_600_000_000_000
            + minute * 60_000_000_000
            + second * 1_000_000_000
            + microsecond * 1_000;
        let tzinfo = bound.getattr("tzinfo")?;
        if tzinfo.is_none() {
            return Ok(Value::Temporal(TemporalValue::LocalTime {
                nanos_since_midnight: nanos,
            }));
        } else {
            let offset_seconds = utc_offset_seconds(bound)?;
            return Ok(Value::Temporal(TemporalValue::Time {
                nanos_since_midnight: nanos,
                offset_seconds,
            }));
        }
    }

    // Check for BTIC temporal interval (PyBtic instance)
    if let Ok(btic) = bound.extract::<crate::btic::PyBtic>() {
        return Ok(Value::Temporal(TemporalValue::Btic {
            lo: btic.inner.lo(),
            hi: btic.inner.hi(),
            meta: btic.inner.meta(),
        }));
    }

    // Check for a learned-sparse vector (PySparseVector instance). This MUST come
    // before the `PyDict` branch below: a sparse vector is conceptually a
    // `{term_id: weight}` mapping, so without an explicit class extraction first a
    // user-built `SparseVector` would be mis-ingested as a `Value::Map`.
    if let Ok(sv) = bound.extract::<crate::sparse::PySparseVector>() {
        return Ok(Value::SparseVector {
            indices: sv.inner.indices().to_vec(),
            values: sv.inner.values().to_vec(),
        });
    }

    // Check primitive types in order of specificity
    if let Ok(b) = obj.extract::<bool>(py) {
        return Ok(Value::Bool(b));
    }
    if let Some(number) = number_from_py(bound)? {
        return Ok(number);
    }
    if let Ok(s) = obj.extract::<String>(py) {
        return Ok(Value::String(s));
    }

    // Python `bytes`/`bytearray` map to raw `Value::Bytes` (round-trips with the
    // `Value::Bytes => PyBytes` direction); without this they fall through to Null.
    if let Ok(b) = bound.cast::<PyBytes>() {
        return Ok(Value::Bytes(b.as_bytes().to_vec()));
    }
    if let Ok(b) = bound.cast::<pyo3::types::PyByteArray>() {
        return Ok(Value::Bytes(b.to_vec()));
    }

    if let Ok(l) = bound.cast::<PyList>() {
        let this = Container::enter(bound, outer)?;
        let mut vec = Vec::new();
        for item in l {
            vec.push(py_object_to_value_inside(py, &item.into(), Some(&this))?);
        }
        return Ok(Value::List(vec));
    }

    if let Ok(d) = bound.cast::<PyDict>() {
        let this = Container::enter(bound, outer)?;
        let mut map = HashMap::new();
        for (k, v) in d {
            let key = k.extract::<String>()?;
            let val = py_object_to_value_inside(py, &v.into(), Some(&this))?;
            map.insert(key, val);
        }
        return Ok(Value::Map(map));
    }

    // Unrecognized Python types must NOT be silently coerced to `Value::Null`
    // (that would drop the caller's data without warning). Raise `TypeError`.
    let type_name = bound.get_type().name()?;
    Err(pyo3::exceptions::PyTypeError::new_err(format!(
        "cannot convert Python object of type '{type_name}' to a Uni value"
    )))
}

/// Convert Python params dict to Rust params.
pub fn prepare_params(
    py: Python,
    params: Option<HashMap<String, Py<PyAny>>>,
) -> PyResult<HashMap<String, Value>> {
    let mut rust_params = HashMap::new();
    if let Some(p) = params {
        for (k, v) in p {
            let val = py_object_to_value(py, &v)?;
            rust_params.insert(k, val);
        }
    }
    Ok(rust_params)
}

/// Convert an optional Python params dict to Rust params, preserving the
/// `None`/`Some` distinction so callers can pick the parameterized vs.
/// parameter-free query path.
pub fn convert_params(
    py: Python,
    params: Option<HashMap<String, Py<PyAny>>>,
) -> PyResult<Option<HashMap<String, Value>>> {
    match params {
        Some(p) => {
            let mut map = HashMap::with_capacity(p.len());
            for (k, v) in p {
                map.insert(k, py_object_to_value(py, &v)?);
            }
            Ok(Some(map))
        }
        None => Ok(None),
    }
}

/// Build a bulk-writer progress callback that forwards each `BulkProgress`
/// update to the given Python callable.
///
/// The Python object is not `Send`, but the bulk-writer requires a `Send`
/// closure; the returned closure always re-attaches the GIL before touching it,
/// so the `unsafe impl Send` wrapper is sound (the object is only ever used
/// while the GIL is held).
pub fn make_progress_callback(
    cb: Py<PyAny>,
) -> impl Fn(::uni_db::api::bulk::BulkProgress) + Send + 'static {
    struct PyProgressWrapper {
        py_obj: Py<PyAny>,
    }
    // SAFETY: `py_obj` is only dereferenced inside `Python::attach`, i.e. with
    // the GIL held, so it is never accessed concurrently from Rust threads.
    unsafe impl Send for PyProgressWrapper {}

    let wrapper = PyProgressWrapper { py_obj: cb };
    move |progress: ::uni_db::api::bulk::BulkProgress| {
        Python::attach(|py| {
            let py_progress = crate::types::BulkProgress {
                phase: format!("{:?}", progress.phase),
                rows_processed: progress.rows_processed,
                total_rows: progress.total_rows,
                current_label: progress.current_label.clone(),
                elapsed_secs: progress.elapsed.as_secs_f64(),
            };
            // The load goes on when the callback raises, but not silently: the
            // error goes to `sys.unraisablehook`, like one in a `__del__`.
            let called = Py::new(py, py_progress).and_then(|p| wrapper.py_obj.call1(py, (p,)));
            if let Err(e) = called {
                e.write_unraisable(py, Some(wrapper.py_obj.bind(py)));
            }
        });
    }
}

/// Map a Rust `WriteLease` to its Python representation.
///
/// `WriteLease` is `#[non_exhaustive]`, so a catch-all is unavoidable — but it
/// no longer swallows `Custom`, which used to report as `Local`: "no external
/// coordination" for a lease that is externally coordinated. A future Rust
/// variant still lands on `Custom` rather than `Local`, which is the safer of
/// the two wrong answers, since it at least says "not the local lock".
pub fn write_lease_to_py(
    wl: &::uni_db::api::multi_agent::WriteLease,
) -> crate::types::PyWriteLease {
    match wl {
        ::uni_db::api::multi_agent::WriteLease::DynamoDB { table } => crate::types::PyWriteLease {
            variant: crate::types::WriteLeaseVariant::DynamoDB {
                table: table.clone(),
            },
        },
        ::uni_db::api::multi_agent::WriteLease::Local => crate::types::PyWriteLease {
            variant: crate::types::WriteLeaseVariant::Local,
        },
        ::uni_db::api::multi_agent::WriteLease::Unenforced => crate::types::PyWriteLease {
            variant: crate::types::WriteLeaseVariant::Unenforced,
        },
        _ => crate::types::PyWriteLease {
            variant: crate::types::WriteLeaseVariant::Custom,
        },
    }
}

/// Convert a borrowed Python params dict to Rust params.
pub fn convert_params_ref(
    py: Python,
    params: &HashMap<String, Py<PyAny>>,
) -> PyResult<HashMap<String, Value>> {
    let mut map = HashMap::with_capacity(params.len());
    for (k, v) in params {
        map.insert(k.clone(), py_object_to_value(py, v)?);
    }
    Ok(map)
}

/// Convert a single query result row to a Python `Row`, as a query result
/// holds them.
///
/// Shared by the sync and async cursor `fetch_*` / iteration paths, so a
/// cursor yields the same type as `QueryResult` and the builders' `fetch_one`.
pub fn row_to_py(py: Python, row: &::uni_db::Row) -> PyResult<Py<PyAny>> {
    let columns: Vec<String> = row.columns().to_vec();
    let mut values = Vec::with_capacity(columns.len());
    for col in &columns {
        let val = row.value(col).unwrap_or(&::uni_db::Value::Null);
        values.push(value_to_py(py, val)?);
    }
    let py_row = crate::types::PyRow { columns, values };
    Ok(Py::new(py, py_row)?.into_any())
}

/// Convert query result rows to Python Row objects.
pub fn rows_to_py(py: Python, rows: Vec<::uni_db::Row>) -> PyResult<Vec<Py<PyAny>>> {
    rows.iter().map(|row| row_to_py(py, row)).collect()
}

/// Convert Locy rows (HashMap<String, Value>) to a Python list of dicts.
pub(crate) fn locy_rows_to_py(
    py: Python,
    rows: Vec<HashMap<String, Value>>,
) -> PyResult<Vec<Py<PyAny>>> {
    let mut result = Vec::new();
    for row in rows {
        let dict = PyDict::new(py);
        for (col_name, val) in row {
            dict.set_item(&col_name, value_to_py(py, &val)?)?;
        }
        result.push(dict.into());
    }
    Ok(result)
}

/// Convert a Locy DerivationNode to a Python dict.
fn derivation_node_to_py(py: Python, node: uni_locy::DerivationNode) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("rule", &node.rule)?;
    dict.set_item("clause_index", node.clause_index)?;
    dict.set_item("priority", node.priority)?;

    let bindings_dict = PyDict::new(py);
    for (k, v) in node.bindings {
        bindings_dict.set_item(&k, value_to_py(py, &v)?)?;
    }
    dict.set_item("bindings", bindings_dict)?;

    let along_dict = PyDict::new(py);
    for (k, v) in node.along_values {
        along_dict.set_item(&k, value_to_py(py, &v)?)?;
    }
    dict.set_item("along_values", along_dict)?;

    let children = PyList::empty(py);
    for child in node.children {
        children.append(derivation_node_to_py(py, child)?)?;
    }
    dict.set_item("children", children)?;
    dict.set_item("graph_fact", node.graph_fact)?;
    dict.set_item("proof_probability", node.proof_probability)?;

    let neural_calls = PyList::empty(py);
    for call in node.neural_calls {
        let call_dict = PyDict::new(py);
        call_dict.set_item("model_name", &call.model_name)?;
        call_dict.set_item("model_version", &call.model_version)?;
        call_dict.set_item("raw_probability", call.raw_probability)?;
        call_dict.set_item("calibrated_probability", call.calibrated_probability)?;
        if let Some(band) = call.confidence_band {
            let band_dict = PyDict::new(py);
            band_dict.set_item("lower", band.lower)?;
            band_dict.set_item("upper", band.upper)?;
            let (source_name, source_params) = match band.source {
                uni_locy::ConfidenceSource::Conformal { alpha } => {
                    let p = PyDict::new(py);
                    p.set_item("alpha", alpha)?;
                    ("conformal", p)
                }
                uni_locy::ConfidenceSource::EnsembleVariance { n_estimators } => {
                    let p = PyDict::new(py);
                    p.set_item("n_estimators", n_estimators)?;
                    ("ensemble_variance", p)
                }
                uni_locy::ConfidenceSource::Credal {
                    lower_prior,
                    upper_prior,
                } => {
                    let p = PyDict::new(py);
                    p.set_item("lower_prior", lower_prior)?;
                    p.set_item("upper_prior", upper_prior)?;
                    ("credal", p)
                }
            };
            band_dict.set_item("source", source_name)?;
            band_dict.set_item("source_params", source_params)?;
            call_dict.set_item("confidence_band", band_dict)?;
        } else {
            call_dict.set_item("confidence_band", py.None())?;
        }
        neural_calls.append(call_dict)?;
    }
    dict.set_item("neural_calls", neural_calls)?;

    Ok(dict.into())
}

/// Convert a Locy Modification to a Python dict.
fn modification_to_py(py: Python, m: uni_locy::Modification) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    match m {
        uni_locy::Modification::RemoveEdge {
            source_var,
            target_var,
            edge_var,
            edge_type,
            match_properties,
            eid,
            source_vid,
            target_vid,
        } => {
            dict.set_item("type", "remove_edge")?;
            dict.set_item("eid", eid.map(|e| e.as_u64()))?;
            dict.set_item("source_vid", source_vid.map(|v| v.as_u64()))?;
            dict.set_item("target_vid", target_vid.map(|v| v.as_u64()))?;
            dict.set_item("source_var", source_var)?;
            dict.set_item("target_var", target_var)?;
            dict.set_item("edge_var", edge_var)?;
            dict.set_item("edge_type", edge_type)?;
            let props_dict = PyDict::new(py);
            for (k, v) in match_properties {
                props_dict.set_item(&k, value_to_py(py, &v)?)?;
            }
            dict.set_item("match_properties", props_dict)?;
        }
        uni_locy::Modification::ChangeProperty {
            element_var,
            property,
            old_value,
            new_value,
            vid,
            eid,
        } => {
            dict.set_item("type", "change_property")?;
            dict.set_item("vid", vid.map(|v| v.as_u64()))?;
            dict.set_item("eid", eid.map(|e| e.as_u64()))?;
            dict.set_item("element_var", element_var)?;
            dict.set_item("property", property)?;
            dict.set_item("old_value", value_to_py(py, &old_value)?)?;
            dict.set_item("new_value", value_to_py(py, &new_value)?)?;
        }
        uni_locy::Modification::AddEdge {
            source_var,
            target_var,
            edge_type,
            properties,
            source_vid,
            target_vid,
        } => {
            dict.set_item("type", "add_edge")?;
            dict.set_item("source_vid", source_vid.map(|v| v.as_u64()))?;
            dict.set_item("target_vid", target_vid.map(|v| v.as_u64()))?;
            dict.set_item("source_var", source_var)?;
            dict.set_item("target_var", target_var)?;
            dict.set_item("edge_type", edge_type)?;
            let props_dict = PyDict::new(py);
            for (k, v) in properties {
                props_dict.set_item(&k, value_to_py(py, &v)?)?;
            }
            dict.set_item("properties", props_dict)?;
        }
    }
    Ok(dict.into())
}

/// Convert a Locy CommandResult to a Python dict.
fn command_result_to_py(py: Python, cmd: uni_locy::CommandResult) -> PyResult<Py<PyAny>> {
    use crate::types::*;
    match cmd {
        uni_locy::CommandResult::Query(rows) => {
            let rows_py = locy_rows_to_py(py, rows)?;
            let list = PyList::new(py, &rows_py)?;
            Ok(Py::new(py, PyQueryCommandResult { rows: list.into() })?.into_any())
        }
        uni_locy::CommandResult::Assume { results, derived } => {
            // `rows` is the first row-producing body result's rows, depth
            // first (`CommandResult::rows`), kept for callers of the
            // flat-rows shape; an empty list when no body command produced
            // rows, which `has_rows` records for `LocyResult.rows`.
            let rows = results
                .iter()
                .find_map(uni_locy::CommandResult::rows)
                .cloned();
            let has_rows = rows.is_some();
            let rows_list = PyList::new(py, &locy_rows_to_py(py, rows.unwrap_or_default())?)?;
            let results_list = PyList::empty(py);
            for r in results {
                results_list.append(command_result_to_py(py, r)?)?;
            }
            let derived_dict = PyDict::new(py);
            for (rule_name, rule_rows) in derived {
                derived_dict.set_item(&rule_name, locy_rows_to_py(py, rule_rows)?)?;
            }
            Ok(Py::new(
                py,
                PyAssumeCommandResult {
                    results: results_list.into(),
                    derived: derived_dict.into(),
                    rows: rows_list.into(),
                    has_rows,
                },
            )?
            .into_any())
        }
        uni_locy::CommandResult::Explain(node) => {
            let tree = derivation_node_to_py(py, node)?;
            Ok(Py::new(py, PyExplainCommandResult { tree })?.into_any())
        }
        uni_locy::CommandResult::Abduce(result) => {
            let mods = PyList::empty(py);
            for vm in result.modifications {
                let mod_dict = PyDict::new(py);
                mod_dict.set_item("modification", modification_to_py(py, vm.modification)?)?;
                mod_dict.set_item("validated", vm.validated)?;
                mod_dict.set_item("cost", vm.cost)?;
                mods.append(mod_dict)?;
            }
            Ok(Py::new(
                py,
                PyAbduceCommandResult {
                    modifications: mods.into(),
                },
            )?
            .into_any())
        }
        uni_locy::CommandResult::Derive { affected } => {
            Ok(Py::new(py, PyDeriveCommandResult { affected })?.into_any())
        }
        uni_locy::CommandResult::Cypher(rows) => {
            let rows_py = locy_rows_to_py(py, rows)?;
            let list = PyList::new(py, &rows_py)?;
            Ok(Py::new(py, PyCypherCommandResult { rows: list.into() })?.into_any())
        }
        uni_locy::CommandResult::Calibrate(c) => {
            let d = PyDict::new(py);
            d.set_item("type", "calibrate")?;
            d.set_item("model_name", &c.model_name)?;
            d.set_item("method", format!("{:?}", c.method))?;
            d.set_item("n_samples", c.n_samples)?;
            d.set_item("n_unlabelled", c.n_unlabelled)?;
            d.set_item("holdout_size", c.holdout_size)?;
            d.set_item("raw_brier", c.raw_brier)?;
            d.set_item("raw_ece", c.raw_ece)?;
            d.set_item("calibrated_brier", c.calibrated_brier)?;
            d.set_item("calibrated_ece", c.calibrated_ece)?;
            match c.confidence_band_quantile {
                Some(q) => d.set_item("confidence_band_quantile", q)?,
                None => d.set_item("confidence_band_quantile", py.None())?,
            }
            // Surface the fitted calibrator so Python callers can apply
            // it to raw classifier outputs (e.g. to rescore a ranked
            // queue with calibrated probabilities).
            let py_cal = Py::new(
                py,
                crate::types::PyCalibrator {
                    inner: c.calibrator.clone(),
                },
            )?;
            d.set_item("calibrator", py_cal)?;
            Ok(d.into_any().unbind())
        }
        uni_locy::CommandResult::Validate(v) => {
            let d = PyDict::new(py);
            d.set_item("type", "validate")?;
            d.set_item("rule_name", &v.rule_name)?;
            d.set_item("prob_column", &v.prob_column)?;
            d.set_item("n_samples", v.n_samples)?;
            d.set_item("n_unlabelled", v.n_unlabelled)?;
            let metrics = PyDict::new(py);
            for (m, val) in &v.metrics {
                metrics.set_item(format!("{:?}", m), *val)?;
            }
            d.set_item("metrics", metrics)?;
            Ok(d.into_any().unbind())
        }
    }
}

/// Parse the Python spelling of [`uni_locy::GoalDirected`].
///
/// Accepts `"auto"` (the default), `"off"`, `"on"` or `"shadow"`,
/// case-insensitively. Anything else is
/// a `ValueError` (a non-string a `TypeError`) rather than a fallback to the
/// default, so a misspelt mode cannot silently run the full evaluation.
pub(crate) fn parse_goal_directed(v: &Bound<'_, PyAny>) -> PyResult<::uni_locy::GoalDirected> {
    let raw: String = v.extract()?;
    match raw.to_ascii_lowercase().as_str() {
        "auto" => Ok(::uni_locy::GoalDirected::Auto),
        "off" => Ok(::uni_locy::GoalDirected::Off),
        "on" => Ok(::uni_locy::GoalDirected::On),
        "shadow" => Ok(::uni_locy::GoalDirected::Shadow),
        _ => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "invalid goal_directed '{raw}'; expected one of 'auto', 'off', 'on', 'shadow'"
        ))),
    }
}

/// Parse the Python spelling of [`uni_locy::ReturnedRules`]: `"all"` (the
/// default), `"none"`, or a list of rule names.
///
/// A string other than those two is a `ValueError`, not a one-rule list, so
/// a misspelt mode cannot silently return nothing.
pub(crate) fn parse_returned_rules(v: &Bound<'_, PyAny>) -> PyResult<::uni_locy::ReturnedRules> {
    if let Ok(raw) = v.extract::<String>() {
        return match raw.to_ascii_lowercase().as_str() {
            "all" => Ok(::uni_locy::ReturnedRules::All),
            "none" => Ok(::uni_locy::ReturnedRules::Nothing),
            _ => Err(pyo3::exceptions::PyValueError::new_err(format!(
                "invalid returned_rules '{raw}'; expected 'all', 'none' or a list of rule names"
            ))),
        };
    }
    Ok(::uni_locy::ReturnedRules::Only(v.extract::<Vec<String>>()?))
}

/// The Python value of a [`uni_locy::ReturnedRules`]: `"all"`, `"none"` or
/// the list of rule names.
pub(crate) fn returned_rules_to_py(
    py: Python<'_>,
    rules: &::uni_locy::ReturnedRules,
) -> PyResult<Py<PyAny>> {
    use pyo3::IntoPyObjectExt;
    match rules {
        ::uni_locy::ReturnedRules::All => "all".into_py_any(py),
        ::uni_locy::ReturnedRules::Nothing => "none".into_py_any(py),
        ::uni_locy::ReturnedRules::Only(names) => names.clone().into_py_any(py),
    }
}

/// The Python spelling of a [`uni_locy::GoalDirected`] mode.
pub(crate) fn goal_directed_name(mode: ::uni_locy::GoalDirected) -> &'static str {
    match mode {
        ::uni_locy::GoalDirected::Auto => "auto",
        ::uni_locy::GoalDirected::Off => "off",
        ::uni_locy::GoalDirected::On => "on",
        ::uni_locy::GoalDirected::Shadow => "shadow",
    }
}

/// Extract a LocyConfig from a Python config dict.
pub const LOCY_CONFIG_KEYS: &[&str] = &[
    "max_iterations",
    "timeout",
    "allow_partial",
    "max_explain_depth",
    "max_slg_depth",
    "max_abduce_candidates",
    "max_abduce_results",
    "max_derived_bytes",
    "deterministic_best_by",
    "strict_probability_domain",
    "probability_epsilon",
    "exact_probability",
    "max_bdd_variables",
    "top_k_proofs",
    "goal_directed",
    "returned_rules",
    "params",
    "classifier_registry",
    "semiring",
    "neural_predicates_preview",
    "classifier_cache_max",
];

pub(crate) fn extract_locy_config_value(
    config: &Bound<'_, PyAny>,
) -> PyResult<uni_locy::LocyConfig> {
    if let Ok(config) = config.extract::<crate::types::PyLocyConfig>() {
        return Ok(config.inner);
    }
    extract_locy_config(config.py(), config.extract()?)
}

pub(crate) fn parse_fork_index_kind(kind: &str) -> PyResult<uni_store::fork::ForkLocalIndexKind> {
    use uni_store::fork::ForkLocalIndexKind;
    match kind {
        "scalar_btree" => Ok(ForkLocalIndexKind::ScalarBtree),
        "sorted" => Ok(ForkLocalIndexKind::Sorted),
        "vid_uid" => Ok(ForkLocalIndexKind::VidUid),
        "vector" => Ok(ForkLocalIndexKind::Vector),
        "full_text" => Ok(ForkLocalIndexKind::FullText),
        "sparse" => Ok(ForkLocalIndexKind::Sparse),
        _ => Err(pyo3::exceptions::PyValueError::new_err(
            "kind must be scalar_btree, sorted, vid_uid, vector, full_text, or sparse",
        )),
    }
}

pub(crate) fn parse_semiring(value: &Bound<'_, PyAny>) -> PyResult<uni_locy::types::SemiringKind> {
    use uni_locy::types::SemiringKind;
    if let Ok(name) = value.extract::<String>() {
        return match name.as_str() {
            "add_mult_prob" => Ok(SemiringKind::AddMultProb),
            "max_min_prob" => Ok(SemiringKind::MaxMinProb),
            "bdd_exact" => Ok(SemiringKind::BddExact),
            _ => Err(pyo3::exceptions::PyValueError::new_err(
                "semiring must be 'add_mult_prob', 'max_min_prob', 'bdd_exact', or {'top_k_proofs': k}",
            )),
        };
    }
    let spec: HashMap<String, u32> = value.extract()?;
    if spec.len() == 1
        && let Some(k) = spec.get("top_k_proofs")
    {
        return Ok(SemiringKind::TopKProofs { k: *k });
    }
    Err(pyo3::exceptions::PyValueError::new_err(
        "semiring dict must contain exactly 'top_k_proofs'",
    ))
}

pub fn extract_locy_config(
    py: Python,
    config: HashMap<String, Py<PyAny>>,
) -> PyResult<::uni_db::locy::LocyConfig> {
    if let Some(unknown) = config
        .keys()
        .find(|key| !LOCY_CONFIG_KEYS.contains(&key.as_str()))
    {
        return Err(pyo3::exceptions::PyValueError::new_err(format!(
            "unknown Locy config key '{unknown}'; accepted keys are: {}",
            LOCY_CONFIG_KEYS.join(", ")
        )));
    }
    let mut locy_config = ::uni_db::locy::LocyConfig::default();
    if let Some(v) = config.get("max_iterations") {
        locy_config.max_iterations = v.extract::<usize>(py)?;
    }
    if let Some(v) = config.get("timeout") {
        locy_config.timeout = py_optional_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("allow_partial") {
        locy_config.allow_partial = v.extract::<bool>(py)?;
    }
    if let Some(v) = config.get("max_explain_depth") {
        locy_config.max_explain_depth = v.extract::<usize>(py)?;
    }
    if let Some(v) = config.get("max_slg_depth") {
        crate::types::deprecation_warning(py, crate::types::MAX_SLG_DEPTH_DEPRECATED)?;
        #[expect(deprecated, reason = "accepted so existing configurations still run")]
        {
            locy_config.max_slg_depth = v.extract::<usize>(py)?;
        }
    }
    if let Some(v) = config.get("max_abduce_candidates") {
        locy_config.max_abduce_candidates = v.extract::<usize>(py)?;
    }
    if let Some(v) = config.get("max_abduce_results") {
        locy_config.max_abduce_results = v.extract::<usize>(py)?;
    }
    if let Some(v) = config.get("max_derived_bytes") {
        locy_config.max_derived_bytes = v.extract::<usize>(py)?;
    }
    if let Some(v) = config.get("deterministic_best_by") {
        locy_config.deterministic_best_by = v.extract::<bool>(py)?;
    }
    if let Some(v) = config.get("strict_probability_domain") {
        locy_config.strict_probability_domain = v.extract::<bool>(py)?;
    }
    if let Some(v) = config.get("probability_epsilon") {
        locy_config.probability_epsilon = v.extract::<f64>(py)?;
    }
    if let Some(v) = config.get("exact_probability") {
        locy_config.exact_probability = v.extract::<bool>(py)?;
    }
    if let Some(v) = config.get("max_bdd_variables") {
        locy_config.max_bdd_variables = v.extract::<usize>(py)?;
    }
    if let Some(v) = config.get("top_k_proofs") {
        locy_config.top_k_proofs = v.extract::<usize>(py)?;
    }
    if let Some(v) = config.get("goal_directed") {
        locy_config.goal_directed = parse_goal_directed(v.bind(py))?;
    }
    if let Some(v) = config.get("returned_rules") {
        locy_config.returned_rules = parse_returned_rules(v.bind(py))?;
    }
    if let Some(v) = config.get("params") {
        let params_map = v.extract::<HashMap<String, Py<PyAny>>>(py)?;
        locy_config.params = prepare_params(py, Some(params_map))?;
    }
    if let Some(v) = config.get("classifier_registry") {
        let raw = v.extract::<HashMap<String, Py<PyAny>>>(py)?;
        let registry = crate::classifier::build_classifier_registry(py, raw)?;
        locy_config.classifier_registry = registry;
    }
    if let Some(v) = config.get("semiring") {
        locy_config.semiring = parse_semiring(v.bind(py))?;
    }
    if let Some(v) = config.get("neural_predicates_preview") {
        locy_config.neural_predicates_preview = v.extract(py)?;
    }
    if let Some(v) = config.get("classifier_cache_max") {
        locy_config.classifier_cache_max = v.extract(py)?;
    }
    // NeuralProvenance side-channel store for this config. Not required for
    // EXPLAIN's `neural_calls`: the engine installs a store for every
    // evaluation whose config carries none (`LocyEngine::
    // evaluate_compiled_capturing_inner`), which is what a `LocyConfig`
    // object passed to `with_config` relies on. Kept so a dict-built config
    // run more than once shares one store, as before.
    locy_config.classifier_provenance_store =
        Some(std::sync::Arc::new(::uni_locy::NeuralProvenanceStore::new()));
    Ok(locy_config)
}

/// Convert the optional incompleteness diagnostics to a Python dict (or `None`).
///
/// Present only on the `allow_partial` path; `None` for a complete evaluation.
fn locy_incomplete_to_py(
    py: Python,
    incomplete: Option<&uni_db::LocyIncomplete>,
) -> PyResult<Py<PyAny>> {
    let Some(d) = incomplete else {
        return Ok(py.None());
    };
    let dict = PyDict::new(py);
    dict.set_item("reason", d.reason.as_str())?;
    dict.set_item("elapsed_ms", d.elapsed_ms)?;
    dict.set_item("limit_ms", d.limit_ms)?;
    dict.set_item("max_iterations", d.max_iterations)?;
    dict.set_item("completed_strata", d.completed_strata)?;
    dict.set_item("total_strata", d.total_strata)?;
    dict.set_item("incomplete_rules", PyList::new(py, &d.incomplete_rules)?)?;
    dict.set_item("skipped_rules", PyList::new(py, &d.skipped_rules)?)?;
    dict.set_item(
        "complement_rules_affected",
        PyList::new(py, &d.complement_rules_affected)?,
    )?;
    Ok(dict.into())
}

/// Convert compile-time warnings to a Python list of dicts.
///
/// Mirrors the `RuntimeWarning` shape (`code` / `message` / `rule_name`);
/// `CompilerWarning` carries no `variable_count` or `key_group`.
///
/// These were previously dropped at the PyO3 boundary entirely, so warnings the
/// compiler had already emitted were invisible from Python. Issue #159 was
/// filed against a program that warns at compile time.
///
/// The code string comes from [`uni_locy::types::WarningCode::as_str`] rather
/// than a match here.
/// That match is exhaustive with no `_` arm, so a new variant fails to compile
/// instead of silently reaching Python under a wrong or generic name — but it
/// has to live in `uni-locy` to be useful, because this crate is excluded from
/// every workspace build lane and so is compiled only when a wheel is built.
fn compile_warnings_to_py(
    py: Python,
    warnings: &[uni_locy::types::CompilerWarning],
) -> PyResult<Py<PyAny>> {
    let list = PyList::empty(py);
    for w in warnings {
        let wd = PyDict::new(py);
        wd.set_item("code", w.code.as_str())?;
        wd.set_item("message", &w.message)?;
        wd.set_item("rule_name", &w.rule_name)?;
        list.append(wd)?;
    }
    Ok(list.into())
}

/// Convert a LocyResult to a Python dict.
pub fn locy_result_to_py(py: Python, result: uni_db::locy::LocyResult) -> PyResult<Py<PyAny>> {
    let result = result.into_inner();
    // Capture before the by-value field moves below — `timed_out()`
    // borrows `&result`, which would conflict afterwards.
    let timed_out = result.timed_out();
    let dict = PyDict::new(py);

    // derived: HashMap<String, Vec<Row>> -> Python dict of lists of dicts
    let derived_dict = PyDict::new(py);
    let all = py
        .detach(|| pyo3_async_runtimes::tokio::get_runtime().block_on(result.derived_rules()))
        .map_err(crate::exceptions::uni_error_to_pyerr)?;
    for (rule_name, rows) in all {
        derived_dict.set_item(rule_name, locy_rows_to_py(py, rows.clone())?)?;
    }
    dict.set_item("derived", derived_dict)?;
    // Every warning, the left-out rules' derivation's included (it ran above).
    let warnings = result.warnings().to_vec();

    // stats
    let stats = crate::types::LocyStats {
        strata_evaluated: result.stats.strata_evaluated,
        total_iterations: result.stats.total_iterations,
        derived_nodes: result.stats.derived_nodes,
        derived_edges: result.stats.derived_edges,
        evaluation_time_secs: result.stats.evaluation_time.as_secs_f64(),
        queries_executed: result.stats.queries_executed,
        mutations_executed: result.stats.mutations_executed,
        peak_memory_bytes: result.stats.peak_memory_bytes,
        hypothetical_strata_evaluated: result.stats.hypothetical_strata_evaluated,
        hypothetical_strata_reused: result.stats.hypothetical_strata_reused,
        hypothetical_facts_derived: result.stats.hypothetical_facts_derived,
        sequenced_strata_evaluated: result.stats.sequenced_strata_evaluated,
        sequenced_strata_reused: result.stats.sequenced_strata_reused,
    };
    dict.set_item("stats", stats.into_py_any(py)?)?;

    // command_results
    let cmd_list = PyList::empty(py);
    for cmd in result.command_results {
        cmd_list.append(command_result_to_py(py, cmd)?)?;
    }
    dict.set_item("command_results", cmd_list)?;

    // warnings: Vec<RuntimeWarning> -> list of dicts
    let warn_list = PyList::empty(py);
    for w in &warnings {
        warn_list.append(runtime_warning_to_py(py, w)?)?;
    }
    dict.set_item("warnings", warn_list)?;

    // compile_warnings: Vec<CompilerWarning> -> list of dicts
    dict.set_item(
        "compile_warnings",
        compile_warnings_to_py(py, &result.compile_warnings)?,
    )?;

    // approximate_groups: HashMap<String, Vec<String>> -> Python dict of lists
    let approx_dict = PyDict::new(py);
    for (rule_name, groups) in result.approximate_groups {
        let group_list = PyList::new(py, groups.iter().map(|s| s.as_str()))?;
        approx_dict.set_item(&rule_name, group_list)?;
    }
    dict.set_item("approximate_groups", approx_dict)?;

    dict.set_item("timed_out", timed_out)?;
    dict.set_item(
        "incomplete",
        locy_incomplete_to_py(py, result.incomplete.as_ref())?,
    )?;

    Ok(dict.into())
}

/// Convert QueryMetrics to a Python dict.
pub fn query_metrics_to_py(py: Python, m: &::uni_db::QueryMetrics) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("parse_time_ms", m.parse_time.as_secs_f64() * 1000.0)?;
    dict.set_item("plan_time_ms", m.plan_time.as_secs_f64() * 1000.0)?;
    dict.set_item("exec_time_ms", m.exec_time.as_secs_f64() * 1000.0)?;
    dict.set_item("total_time_ms", m.total_time.as_secs_f64() * 1000.0)?;
    dict.set_item("rows_returned", m.rows_returned)?;
    dict.set_item("rows_scanned", m.rows_scanned)?;
    dict.set_item("bytes_read", m.bytes_read)?;
    dict.set_item("plan_cache_hit", m.plan_cache_hit)?;
    dict.set_item("l0_reads", m.l0_reads)?;
    dict.set_item("branch_scans", m.branch_scans)?;
    dict.set_item("snapshot_reads", m.snapshot_reads)?;
    dict.set_item("index_scans", m.index_scans)?;
    dict.set_item("index_comparisons", m.index_comparisons)?;
    dict.set_item("scans_reported", m.scans_reported)?;
    dict.set_item("vector_index_scans", m.vector_index_scans)?;
    dict.set_item("fts_index_scans", m.fts_index_scans)?;
    dict.set_item("searches_reported", m.searches_reported)?;
    dict.set_item("storage_reads", m.storage_reads)?;
    dict.set_item("cache_hits", m.cache_hits)?;
    dict.set_item("lance_iops", m.lance_iops)?;
    dict.set_item("subquery_executions", m.subquery_executions)?;
    dict.set_item("physical_plans", m.physical_plans)?;
    dict.set_item(
        "physical_plan_time_ms",
        m.physical_plan_time.as_secs_f64() * 1000.0,
    )?;
    dict.set_item("shortest_path_searches", m.shortest_path_searches)?;
    dict.set_item(
        "shortest_path_adjacency_reads",
        m.shortest_path_adjacency_reads,
    )?;
    dict.set_item("rewrites_declined", m.rewrites_declined)?;
    dict.set_item(
        "rewrites_declined_by_reason",
        m.rewrites_declined_by_reason.clone(),
    )?;
    Ok(dict.into())
}

/// Convert an ExecuteResult to a Python ExecuteResult.
pub fn execute_result_to_py(
    py: Python,
    r: ::uni_db::query_crate::ExecuteResult,
) -> PyResult<crate::types::PyExecuteResult> {
    Ok(crate::types::PyExecuteResult {
        affected_rows: r.affected_rows(),
        nodes_created: r.nodes_created(),
        nodes_deleted: r.nodes_deleted(),
        relationships_created: r.relationships_created(),
        relationships_deleted: r.relationships_deleted(),
        properties_set: r.properties_set(),
        properties_removed: r.properties_removed(),
        labels_added: r.labels_added(),
        labels_removed: r.labels_removed(),
        metrics: query_metrics_to_py(py, r.metrics())?,
    })
}

/// One runtime warning as the dict a Python `LocyResult.warnings` holds.
///
/// `code`, `message`, `rule_name`, `variable_count` and `key_group` as
/// before; `severity` is `"info"` for a status report (an exact-resolved
/// shared dependency) and `"warning"` otherwise; `probability` is the
/// structured shared-dependency diagnostic, or `None`. Both result
/// conversions and the lazy `LocyResult.warnings` getter build their dicts
/// here, so a new field is one edit.
pub(crate) fn runtime_warning_to_py<'py>(
    py: Python<'py>,
    w: &uni_locy::RuntimeWarning,
) -> PyResult<Bound<'py, PyDict>> {
    let wd = PyDict::new(py);
    // See `RuntimeWarningCode::as_str`: the mapping lives on the enum in
    // `uni-locy` so a new variant fails a build the workspace lanes run.
    wd.set_item("code", w.code.as_str())?;
    wd.set_item(
        "severity",
        if w.code.is_informational() {
            "info"
        } else {
            "warning"
        },
    )?;
    wd.set_item("message", &w.message)?;
    wd.set_item("rule_name", &w.rule_name)?;
    wd.set_item("variable_count", w.variable_count)?;
    wd.set_item("key_group", w.key_group.as_deref())?;
    match &w.probability {
        Some(d) => {
            let pd = PyDict::new(py);
            pd.set_item("inference_mode", d.inference_mode.as_str())?;
            pd.set_item("resolution", d.resolution.as_str())?;
            pd.set_item("reason", d.reason.as_deref())?;
            pd.set_item("groups_detected", d.groups_detected)?;
            pd.set_item("groups_fallen_back", d.groups_fallen_back)?;
            pd.set_item(
                "configured_bdd_variable_limit",
                d.configured_bdd_variable_limit,
            )?;
            pd.set_item(
                "effective_bdd_variable_limit",
                d.effective_bdd_variable_limit,
            )?;
            wd.set_item("probability", pd)?;
        }
        None => wd.set_item("probability", py.None())?,
    }
    Ok(wd)
}

/// Convert a LocyResult to a Python LocyResult class instance.
pub fn locy_result_to_py_class(
    py: Python,
    result: uni_db::locy::LocyResult,
) -> PyResult<crate::types::PyLocyResult> {
    // `into_parts`, not `into_inner`: the latter discards the metrics the
    // wrapper carries, which is why a Python `LocyResult` had no timing or scan
    // counters while the Cypher `QueryResult` beside it did.
    let (result, metrics) = result.into_parts();
    let metrics = query_metrics_to_py_class(py, &metrics)?;
    // Capture before the by-value field moves below — `timed_out()`
    // borrows `&result`, which would conflict afterwards.
    let timed_out = result.timed_out();
    // The rules the evaluation derived now; the ones it left out (under the
    // default goal-directed mode) are derived on the first `derived` access.
    let lazy = result.lazy_derived().cloned();
    let derived_dict = pyo3::types::PyDict::new(py);
    for (rule_name, rows) in result.evaluated_rules() {
        derived_dict.set_item(rule_name, locy_rows_to_py(py, rows.clone())?)?;
    }

    let stats = crate::types::LocyStats {
        strata_evaluated: result.stats.strata_evaluated,
        total_iterations: result.stats.total_iterations,
        derived_nodes: result.stats.derived_nodes,
        derived_edges: result.stats.derived_edges,
        evaluation_time_secs: result.stats.evaluation_time.as_secs_f64(),
        queries_executed: result.stats.queries_executed,
        mutations_executed: result.stats.mutations_executed,
        peak_memory_bytes: result.stats.peak_memory_bytes,
        hypothetical_strata_evaluated: result.stats.hypothetical_strata_evaluated,
        hypothetical_strata_reused: result.stats.hypothetical_strata_reused,
        hypothetical_facts_derived: result.stats.hypothetical_facts_derived,
        sequenced_strata_evaluated: result.stats.sequenced_strata_evaluated,
        sequenced_strata_reused: result.stats.sequenced_strata_reused,
    };

    let cmd_list = pyo3::types::PyList::empty(py);
    for cmd in result.command_results {
        cmd_list.append(command_result_to_py(py, cmd)?)?;
    }

    // Built before `result.warnings` is moved below.
    let compile_warn_list = compile_warnings_to_py(py, &result.compile_warnings)?;

    let warn_list = pyo3::types::PyList::empty(py);
    for w in &result.warnings {
        warn_list.append(runtime_warning_to_py(py, w)?)?;
    }

    let approx_dict = pyo3::types::PyDict::new(py);
    for (rule_name, groups) in result.approximate_groups {
        let group_list = pyo3::types::PyList::new(py, groups.iter().map(|s| s.as_str()))?;
        approx_dict.set_item(&rule_name, group_list)?;
    }

    // Wrap the derived fact set in the opaque PyDerivedFactSet type
    let derived_fact_set: Py<pyo3::PyAny> = match result.derived_fact_set {
        Some(dfs) => {
            let py_dfs = crate::types::PyDerivedFactSet { inner: Some(dfs) };
            py_dfs.into_py_any(py)?
        }
        None => py.None(),
    };

    let incomplete = locy_incomplete_to_py(py, result.incomplete.as_ref())?;

    Ok(crate::types::PyLocyResult {
        derived: derived_dict.into(),
        lazy: std::sync::Mutex::new(lazy),
        stats: stats.into_py_any(py)?,
        command_results: cmd_list.into(),
        warnings: warn_list.into(),
        compile_warnings: compile_warn_list,
        approximate_groups: approx_dict.into(),
        derived_fact_set,
        timed_out,
        incomplete,
        metrics,
    })
}

/// Convert a `LocyExplainOutput` to a Python dict.
pub fn locy_explain_to_py(
    py: Python,
    output: uni_db::api::locy_result::LocyExplainOutput,
) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("plan_text", &output.plan_text)?;
    dict.set_item("strata_count", output.strata_count)?;
    dict.set_item(
        "rule_names",
        pyo3::types::PyList::new(py, output.rule_names.iter().map(|s| s.as_str()))?,
    )?;
    dict.set_item("has_recursive_strata", output.has_recursive_strata)?;
    dict.set_item(
        "warnings",
        pyo3::types::PyList::new(py, output.warnings.iter().map(|s| s.as_str()))?,
    )?;
    dict.set_item("command_count", output.command_count)?;
    dict.into_py_any(py)
}

/// Convert ExplainOutput to a Python dict.
pub fn explain_output_to_py(
    py: Python,
    output: ::uni_db::ExplainOutput,
) -> PyResult<Py<pyo3::PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("plan_text", &output.plan_text)?;
    dict.set_item("warnings", &output.warnings)?;

    let cost_dict = PyDict::new(py);
    cost_dict.set_item("estimated_rows", output.cost_estimates.estimated_rows)?;
    cost_dict.set_item("estimated_cost", output.cost_estimates.estimated_cost)?;
    dict.set_item("cost_estimates", cost_dict)?;

    let index_usage = PyList::empty(py);
    for usage in &output.index_usage {
        let usage_dict = PyDict::new(py);
        usage_dict.set_item("label_or_type", &usage.label_or_type)?;
        usage_dict.set_item("property", &usage.property)?;
        usage_dict.set_item("index_type", &usage.index_type)?;
        usage_dict.set_item("used", usage.used)?;
        if let Some(reason) = &usage.reason {
            usage_dict.set_item("reason", reason)?;
        }
        index_usage.append(usage_dict)?;
    }
    dict.set_item("index_usage", index_usage)?;

    let suggestions = PyList::empty(py);
    for suggestion in &output.suggestions {
        let sug_dict = PyDict::new(py);
        sug_dict.set_item("label_or_type", &suggestion.label_or_type)?;
        sug_dict.set_item("property", &suggestion.property)?;
        sug_dict.set_item("index_type", &suggestion.index_type)?;
        sug_dict.set_item("reason", &suggestion.reason)?;
        sug_dict.set_item("create_statement", &suggestion.create_statement)?;
        suggestions.append(sug_dict)?;
    }
    dict.set_item("suggestions", suggestions)?;

    Ok(dict.into())
}

/// Convert ProfileOutput to a Python dict.
pub fn profile_output_to_py(
    py: Python,
    profile: ::uni_db::ProfileOutput,
) -> PyResult<Py<pyo3::PyAny>> {
    let profile_dict = PyDict::new(py);
    profile_dict.set_item("total_time_ms", profile.total_time_ms)?;
    profile_dict.set_item("peak_memory_bytes", profile.peak_memory_bytes)?;
    profile_dict.set_item("plan_text", &profile.explain.plan_text)?;
    profile_dict.set_item("logical_planning_ms", profile.logical_planning_ms)?;
    profile_dict.set_item("physical_planning_ms", profile.physical_planning_ms)?;
    profile_dict.set_item("physical_plans", profile.physical_plans)?;
    profile_dict.set_item("warnings", &profile.explain.warnings)?;

    let ops = PyList::empty(py);
    for op in &profile.runtime_stats {
        let op_dict = PyDict::new(py);
        op_dict.set_item("operator", &op.operator)?;
        op_dict.set_item("actual_rows", op.actual_rows)?;
        op_dict.set_item("time_ms", op.time_ms)?;
        op_dict.set_item("memory_bytes", op.memory_bytes)?;
        if let Some(hits) = op.index_hits {
            op_dict.set_item("index_hits", hits)?;
        }
        if let Some(misses) = op.index_misses {
            op_dict.set_item("index_misses", misses)?;
        }
        ops.append(op_dict)?;
    }
    profile_dict.set_item("operators", ops)?;

    Ok(profile_dict.into())
}

// ============================================================================
// Typed conversion functions (Phase 1) — return pyclass instances
// ============================================================================

/// Convert QueryMetrics to a typed PyQueryMetrics instance.
pub fn query_metrics_to_py_class(
    py: Python,
    m: &::uni_db::QueryMetrics,
) -> PyResult<Py<crate::types::PyQueryMetrics>> {
    let metrics = crate::types::PyQueryMetrics {
        parse_time_ms: m.parse_time.as_secs_f64() * 1000.0,
        plan_time_ms: m.plan_time.as_secs_f64() * 1000.0,
        exec_time_ms: m.exec_time.as_secs_f64() * 1000.0,
        total_time_ms: m.total_time.as_secs_f64() * 1000.0,
        rows_returned: m.rows_returned,
        rows_scanned: m.rows_scanned,
        bytes_read: m.bytes_read,
        plan_cache_hit: m.plan_cache_hit,
        l0_reads: m.l0_reads,
        storage_reads: m.storage_reads,
        cache_hits: m.cache_hits,
        branch_scans: m.branch_scans,
        snapshot_reads: m.snapshot_reads,
        index_scans: m.index_scans,
        index_comparisons: m.index_comparisons,
        scans_reported: m.scans_reported,
        vector_index_scans: m.vector_index_scans,
        fts_index_scans: m.fts_index_scans,
        searches_reported: m.searches_reported,
        lance_iops: m.lance_iops,
        subquery_executions: m.subquery_executions,
        physical_plans: m.physical_plans,
        physical_plan_time_ms: m.physical_plan_time.as_secs_f64() * 1000.0,
        shortest_path_searches: m.shortest_path_searches,
        shortest_path_adjacency_reads: m.shortest_path_adjacency_reads,
        rewrites_declined: m.rewrites_declined,
        rewrites_declined_by_reason: m.rewrites_declined_by_reason.clone(),
    };
    Py::new(py, metrics)
}

/// Convert a QueryWarning enum to a PyQueryWarning.
pub fn query_warning_to_py(w: &::uni_db::QueryWarning) -> crate::types::PyQueryWarning {
    match w {
        ::uni_db::QueryWarning::IndexUnavailable {
            label,
            index_name,
            reason,
        } => crate::types::PyQueryWarning {
            code: "index_unavailable".to_string(),
            message: format!(
                "Index '{}' on label '{}' unavailable: {}",
                index_name, label, reason
            ),
        },
        ::uni_db::QueryWarning::NoIndexForFilter { label, property } => {
            crate::types::PyQueryWarning {
                code: "no_index_for_filter".to_string(),
                message: format!("No index on '{}.{}' — full scan required", label, property),
            }
        }
        // Deprecated and no longer emitted; kept mapped for one release.
        #[expect(deprecated, reason = "the variant is kept for one release")]
        ::uni_db::QueryWarning::RrfPointContext => crate::types::PyQueryWarning {
            code: "rrf_point_context".to_string(),
            message: "RRF used in point-query context".to_string(),
        },
        ::uni_db::QueryWarning::NameInOtherCase { .. } => crate::types::PyQueryWarning {
            code: "name_in_other_case".to_string(),
            message: w.to_string(),
        },
        ::uni_db::QueryWarning::Other(msg) => crate::types::PyQueryWarning {
            code: "other".to_string(),
            message: msg.clone(),
        },
    }
}

/// Convert a full QueryResult to a typed PyQueryResult.
pub fn query_result_to_py_class(
    py: Python,
    result: ::uni_db::QueryResult,
) -> PyResult<crate::types::PyQueryResult> {
    let columns = result.columns().to_vec();
    let warnings: Vec<crate::types::PyQueryWarning> =
        result.warnings().iter().map(query_warning_to_py).collect();
    let metrics = query_metrics_to_py_class(py, result.metrics())?;
    let rows = rows_to_py(py, result.into_rows())?;
    Ok(crate::types::PyQueryResult {
        rows,
        metrics,
        warnings,
        columns,
    })
}

/// Convert ExplainOutput to a typed PyExplainOutput.
pub fn explain_output_to_py_class(
    py: Python,
    output: ::uni_db::ExplainOutput,
) -> PyResult<crate::types::PyExplainOutput> {
    let cost_dict = PyDict::new(py);
    cost_dict.set_item("estimated_rows", output.cost_estimates.estimated_rows)?;
    cost_dict.set_item("estimated_cost", output.cost_estimates.estimated_cost)?;

    let index_usage = PyList::empty(py);
    for usage in &output.index_usage {
        let d = PyDict::new(py);
        d.set_item("label_or_type", &usage.label_or_type)?;
        d.set_item("property", &usage.property)?;
        d.set_item("index_type", &usage.index_type)?;
        d.set_item("used", usage.used)?;
        if let Some(reason) = &usage.reason {
            d.set_item("reason", reason)?;
        }
        index_usage.append(d)?;
    }

    let suggestions = PyList::empty(py);
    for s in &output.suggestions {
        let d = PyDict::new(py);
        d.set_item("label_or_type", &s.label_or_type)?;
        d.set_item("property", &s.property)?;
        d.set_item("index_type", &s.index_type)?;
        d.set_item("reason", &s.reason)?;
        d.set_item("create_statement", &s.create_statement)?;
        suggestions.append(d)?;
    }

    Ok(crate::types::PyExplainOutput {
        plan_text: output.plan_text,
        warnings: output.warnings,
        cost_estimates: cost_dict.into(),
        index_usage: index_usage.into(),
        suggestions: suggestions.into(),
    })
}

/// Convert ProfileOutput to a typed PyProfileOutput.
pub fn profile_output_to_py_class(
    py: Python,
    profile: ::uni_db::ProfileOutput,
) -> PyResult<crate::types::PyProfileOutput> {
    let ops = PyList::empty(py);
    for op in &profile.runtime_stats {
        let d = PyDict::new(py);
        d.set_item("operator", &op.operator)?;
        d.set_item("actual_rows", op.actual_rows)?;
        d.set_item("time_ms", op.time_ms)?;
        d.set_item("memory_bytes", op.memory_bytes)?;
        if let Some(hits) = op.index_hits {
            d.set_item("index_hits", hits)?;
        }
        if let Some(misses) = op.index_misses {
            d.set_item("index_misses", misses)?;
        }
        ops.append(d)?;
    }

    Ok(crate::types::PyProfileOutput {
        total_time_ms: profile.total_time_ms,
        peak_memory_bytes: profile.peak_memory_bytes,
        plan_text: profile.explain.plan_text,
        operators: ops.into(),
        logical_planning_ms: profile.logical_planning_ms,
        physical_planning_ms: profile.physical_planning_ms,
        physical_plans: profile.physical_plans,
        warnings: profile.explain.warnings,
    })
}

/// Convert LocyExplainOutput to a typed PyLocyExplainOutput.
pub fn locy_explain_to_py_class(
    output: uni_db::api::locy_result::LocyExplainOutput,
) -> crate::types::PyLocyExplainOutput {
    crate::types::PyLocyExplainOutput {
        plan_text: output.plan_text,
        strata_count: output.strata_count,
        rule_names: output.rule_names,
        has_recursive_strata: output.has_recursive_strata,
        warnings: output.warnings,
        command_count: output.command_count,
    }
}

/// Wrap a Rust [`LocyProfileOutput`] in its Python class.
///
/// [`LocyProfileOutput`]: uni_db::api::locy_result::LocyProfileOutput
pub fn locy_profile_to_py_class(
    output: uni_db::api::locy_result::LocyProfileOutput,
) -> crate::types::PyLocyProfile {
    crate::types::PyLocyProfile { inner: output }
}

/// Extract a CloudStorageConfig from a Python dict.
///
/// The dict must have a `"provider"` key: `"s3"`, `"gcs"`, or `"azure"`.
pub const CLOUD_S3_KEYS: &[&str] = &[
    "provider",
    "bucket",
    "region",
    "endpoint",
    "access_key_id",
    "secret_access_key",
    "session_token",
    "virtual_hosted_style",
];
pub const CLOUD_GCS_KEYS: &[&str] = &[
    "provider",
    "bucket",
    "service_account_path",
    "service_account_key",
];
pub const CLOUD_AZURE_KEYS: &[&str] = &[
    "provider",
    "container",
    "account",
    "access_key",
    "sas_token",
];

pub fn extract_cloud_config(
    py: Python,
    config: &HashMap<String, Py<PyAny>>,
) -> PyResult<uni_common::CloudStorageConfig> {
    let provider = config
        .get("provider")
        .ok_or_else(|| {
            PyErr::new::<pyo3::exceptions::PyValueError, _>(
                "cloud_config must contain a 'provider' key",
            )
        })?
        .extract::<String>(py)?;

    let provider = provider.to_lowercase();
    let accepted = match provider.as_str() {
        "s3" => CLOUD_S3_KEYS,
        "gcs" => CLOUD_GCS_KEYS,
        "azure" => CLOUD_AZURE_KEYS,
        _ => &[],
    };
    if !accepted.is_empty()
        && let Some(key) = config.keys().find(|key| !accepted.contains(&key.as_str()))
    {
        return Err(pyo3::exceptions::PyValueError::new_err(format!(
            "unknown {provider} cloud config key '{key}'; accepted keys are: {}",
            accepted.join(", ")
        )));
    }
    match provider.as_str() {
        "s3" => {
            let bucket = config
                .get("bucket")
                .ok_or_else(|| {
                    PyErr::new::<pyo3::exceptions::PyValueError, _>("S3 config requires 'bucket'")
                })?
                .extract::<String>(py)?;
            let region = config
                .get("region")
                .map(|v| v.extract::<Option<String>>(py))
                .transpose()?
                .flatten();
            let endpoint = config
                .get("endpoint")
                .map(|v| v.extract::<Option<String>>(py))
                .transpose()?
                .flatten();
            let access_key_id = config
                .get("access_key_id")
                .map(|v| v.extract::<Option<String>>(py))
                .transpose()?
                .flatten();
            let secret_access_key = config
                .get("secret_access_key")
                .map(|v| v.extract::<Option<String>>(py))
                .transpose()?
                .flatten();
            let session_token = config
                .get("session_token")
                .map(|v| v.extract::<Option<String>>(py))
                .transpose()?
                .flatten();
            let virtual_hosted_style = config
                .get("virtual_hosted_style")
                .map(|v| v.extract::<bool>(py))
                .transpose()?
                .unwrap_or(false);
            Ok(uni_common::CloudStorageConfig::S3 {
                bucket,
                region,
                endpoint,
                access_key_id,
                secret_access_key,
                session_token,
                virtual_hosted_style,
            })
        }
        "gcs" => {
            let bucket = config
                .get("bucket")
                .ok_or_else(|| {
                    PyErr::new::<pyo3::exceptions::PyValueError, _>("GCS config requires 'bucket'")
                })?
                .extract::<String>(py)?;
            let service_account_path = config
                .get("service_account_path")
                .map(|v| v.extract::<Option<String>>(py))
                .transpose()?
                .flatten();
            let service_account_key = config
                .get("service_account_key")
                .map(|v| v.extract::<Option<String>>(py))
                .transpose()?
                .flatten();
            Ok(uni_common::CloudStorageConfig::Gcs {
                bucket,
                service_account_path,
                service_account_key,
            })
        }
        "azure" => {
            let container = config
                .get("container")
                .ok_or_else(|| {
                    PyErr::new::<pyo3::exceptions::PyValueError, _>(
                        "Azure config requires 'container'",
                    )
                })?
                .extract::<String>(py)?;
            let account = config
                .get("account")
                .ok_or_else(|| {
                    PyErr::new::<pyo3::exceptions::PyValueError, _>(
                        "Azure config requires 'account'",
                    )
                })?
                .extract::<String>(py)?;
            let access_key = config
                .get("access_key")
                .map(|v| v.extract::<Option<String>>(py))
                .transpose()?
                .flatten();
            let sas_token = config
                .get("sas_token")
                .map(|v| v.extract::<Option<String>>(py))
                .transpose()?
                .flatten();
            Ok(uni_common::CloudStorageConfig::Azure {
                container,
                account,
                access_key,
                sas_token,
            })
        }
        other => Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(format!(
            "Unknown cloud provider '{}'. Expected 's3', 'gcs', or 'azure'.",
            other
        ))),
    }
}

/// Every key `apply_uni_config` understands.
///
/// The single source of truth for what `Uni.builder().config({...})` accepts.
/// `apply_uni_config` rejects anything not in this list, and
/// `scripts/ci/check_rust_python_parity.py` reads it to decide which
/// `UniConfig` fields are reachable from Python, so a key added to one and not
/// the other fails a build rather than going quiet.
pub const UNI_CONFIG_KEYS: &[&str] = &[
    "cache_size",
    "parallelism",
    "batch_size",
    "execution_batch_size",
    "max_frontier_size",
    "auto_flush_threshold",
    "commit_channel_capacity",
    "auto_flush_interval",
    "auto_flush_min_mutations",
    "wal_enabled",
    "compaction",
    "throttle",
    "file_sandbox",
    "query_timeout",
    "commit_timeout",
    "max_query_memory",
    "regex_backtrack_limit",
    "max_transaction_memory",
    "max_compaction_rows",
    "max_recursive_cte_iterations",
    "vector_knn_default_k",
    "lance_metadata_cache_bytes",
    "lance_index_cache_bytes",
    "object_store",
    "writer_lease",
    "read_cut_refresh",
    "index_rebuild",
    "strict_schema",
    "defer_embeddings",
    "fork_fragment_warn_threshold",
    "tx_id_reservoir_batch",
    "async_flush_enabled",
    "max_pending_flushes",
    "flush_stream_timeout",
    "drop_fork_drain_timeout",
    "flush_drain_timeout",
    "max_forks",
    "fork_default_ttl",
    "fork_sweeper_interval",
    "disable_fork_sweeper",
    "fork_index_build_threshold",
    "fork_index_builder_interval",
    "disable_fork_index_builder",
    "ssi_enabled",
    "ec_flush_interval",
    "ec_flush_threshold",
    "crdt_decode_mode",
];

pub const COMPACTION_CONFIG_KEYS: &[&str] = &[
    "enabled",
    "max_l1_runs",
    "max_l1_size_bytes",
    "max_l1_age",
    "check_interval",
    "worker_threads",
    "frozen_segments_compact_threshold",
    "version_retention",
];

pub const THROTTLE_CONFIG_KEYS: &[&str] = &["soft_limit", "hard_limit", "base_delay"];

pub const FILE_SANDBOX_CONFIG_KEYS: &[&str] = &["enabled", "allowed_paths"];

pub const OBJECT_STORE_CONFIG_KEYS: &[&str] = &[
    "connect_timeout",
    "read_timeout",
    "write_timeout",
    "max_retries",
    "retry_backoff_base",
    "retry_backoff_max",
];

pub const WRITER_LEASE_CONFIG_KEYS: &[&str] =
    &["ttl", "renew_interval", "acquire_grace", "clock_skew"];

pub const INDEX_REBUILD_CONFIG_KEYS: &[&str] = &[
    "max_retries",
    "retry_delay",
    "worker_check_interval",
    "growth_trigger_ratio",
    "max_index_age",
    "auto_rebuild_enabled",
];

/// Converts a number of seconds given by the caller to a `Duration`.
///
/// Every timeout, interval and TTL the binding accepts goes through here:
/// `Duration::from_secs_f64` panics on a negative, non-finite or too large
/// value, which Python sees as a `PanicException` that `except Exception`
/// does not catch.
///
/// # Errors
///
/// Returns `ValueError` for a negative, NaN, infinite or unrepresentable value.
pub(crate) fn duration_from_seconds(secs: f64) -> PyResult<std::time::Duration> {
    std::time::Duration::try_from_secs_f64(secs).map_err(|_| {
        pyo3::exceptions::PyValueError::new_err(format!(
            "a duration must be finite, non-negative and representable in seconds, got {secs}"
        ))
    })
}

/// A duration given as seconds (a number) or a `datetime.timedelta`.
pub(crate) fn py_duration(v: &Bound<'_, PyAny>) -> PyResult<std::time::Duration> {
    let secs: f64 = if v.hasattr("total_seconds")? {
        v.call_method0("total_seconds")?.extract()?
    } else {
        v.extract()?
    };
    duration_from_seconds(secs)
}

fn py_optional_duration(v: &Bound<'_, PyAny>) -> PyResult<Option<std::time::Duration>> {
    if v.is_none() {
        Ok(None)
    } else {
        py_duration(v).map(Some)
    }
}

/// The nested dict under `key`, refusing a key outside `accepted`.
fn nested_config<'py>(
    py: Python<'py>,
    key: &str,
    value: &Py<PyAny>,
    accepted: &[&str],
) -> PyResult<HashMap<String, Bound<'py, PyAny>>> {
    let map: HashMap<String, Bound<'py, PyAny>> = value.bind(py).extract().map_err(|_| {
        pyo3::exceptions::PyTypeError::new_err(format!("config key '{key}' takes a dict"))
    })?;
    if let Some(unknown) = map.keys().find(|k| !accepted.contains(&k.as_str())) {
        let mut sorted: Vec<&str> = accepted.to_vec();
        sorted.sort_unstable();
        return Err(pyo3::exceptions::PyValueError::new_err(format!(
            "unknown {key} config key '{unknown}'; accepted keys are: {}",
            sorted.join(", ")
        )));
    }
    Ok(map)
}

/// Build a fresh [`uni_common::UniConfig`] from a Python dict.
///
/// Prefer [`apply_uni_config`] when a config already exists: this starts from
/// `UniConfig::default()`, so anything set through a dedicated builder method
/// beforehand is lost.
pub fn extract_uni_config(
    py: Python,
    config: &HashMap<String, Py<PyAny>>,
) -> PyResult<uni_common::UniConfig> {
    let mut uni_config = uni_common::UniConfig::default();
    apply_uni_config(py, &mut uni_config, config)?;
    Ok(uni_config)
}

/// Merge a Python dict into an existing [`uni_common::UniConfig`].
///
/// Two behaviours worth stating, because the previous code had neither.
///
/// **It merges.** `config()` used to assign a value built from
/// `UniConfig::default()`, so `.batch_size(4096).config({"query_timeout": 11})`
/// silently put `batch_size` back to its default. Only the keys actually
/// present in the dict are touched now, so builder methods and `config()`
/// compose in either order and the last write to a given setting wins.
///
/// **It rejects a key it does not understand.** A misspelled `quer_timeout`, or
/// a retired setting such as `partial_lance_writes`,
/// used to be accepted and ignored: the caller asked for a setting, got no
/// error, and got the default. Silently discarding a request is worse than
/// refusing it, so an unknown key is now a `ValueError` naming the key and
/// listing what is accepted.
pub fn apply_uni_config(
    py: Python,
    uni_config: &mut uni_common::UniConfig,
    config: &HashMap<String, Py<PyAny>>,
) -> PyResult<()> {
    if let Some(unknown) = config
        .keys()
        .find(|k| !UNI_CONFIG_KEYS.contains(&k.as_str()))
    {
        let mut accepted: Vec<&str> = UNI_CONFIG_KEYS.to_vec();
        accepted.sort_unstable();
        return Err(pyo3::exceptions::PyValueError::new_err(format!(
            "unknown config key '{unknown}'; accepted keys are: {}",
            accepted.join(", ")
        )));
    }
    if let Some(v) = config.get("cache_size") {
        uni_config.cache_size = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("parallelism") {
        uni_config.parallelism = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("batch_size") {
        uni_config.batch_size = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("execution_batch_size") {
        uni_config.execution_batch_size = v.bind(py).extract::<Option<usize>>()?;
    }
    if let Some(v) = config.get("max_frontier_size") {
        uni_config.max_frontier_size = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("auto_flush_threshold") {
        uni_config.auto_flush_threshold = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("commit_channel_capacity") {
        uni_config.commit_channel_capacity = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("auto_flush_interval") {
        uni_config.auto_flush_interval = py_optional_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("auto_flush_min_mutations") {
        uni_config.auto_flush_min_mutations = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("wal_enabled") {
        uni_config.wal_enabled = v.bind(py).extract::<bool>()?;
    }
    if let Some(v) = config.get("compaction") {
        for (key, v) in nested_config(py, "compaction", v, COMPACTION_CONFIG_KEYS)? {
            match key.as_str() {
                "enabled" => uni_config.compaction.enabled = v.extract::<bool>()?,
                "max_l1_runs" => uni_config.compaction.max_l1_runs = v.extract::<usize>()?,
                "max_l1_size_bytes" => {
                    uni_config.compaction.max_l1_size_bytes = v.extract::<u64>()?
                }
                "max_l1_age" => uni_config.compaction.max_l1_age = py_duration(&v)?,
                "check_interval" => uni_config.compaction.check_interval = py_duration(&v)?,
                // Deprecated; `Uni` build refuses anything but 1.
                "worker_threads" => {
                    #[expect(deprecated, reason = "forwards the value so the build can refuse it")]
                    {
                        uni_config.compaction.worker_threads = v.extract::<usize>()?;
                    }
                }
                "frozen_segments_compact_threshold" => {
                    uni_config.compaction.frozen_segments_compact_threshold =
                        v.extract::<usize>()?
                }
                "version_retention" => uni_config.compaction.version_retention = py_duration(&v)?,
                _ => unreachable!("nested_config admits only COMPACTION_CONFIG_KEYS"),
            }
        }
    }
    if let Some(v) = config.get("throttle") {
        for (key, v) in nested_config(py, "throttle", v, THROTTLE_CONFIG_KEYS)? {
            match key.as_str() {
                "soft_limit" => uni_config.throttle.soft_limit = v.extract::<usize>()?,
                "hard_limit" => uni_config.throttle.hard_limit = v.extract::<usize>()?,
                "base_delay" => uni_config.throttle.base_delay = py_duration(&v)?,
                _ => unreachable!("nested_config admits only THROTTLE_CONFIG_KEYS"),
            }
        }
    }
    if let Some(v) = config.get("file_sandbox") {
        for (key, v) in nested_config(py, "file_sandbox", v, FILE_SANDBOX_CONFIG_KEYS)? {
            match key.as_str() {
                "enabled" => uni_config.file_sandbox.enabled = v.extract::<bool>()?,
                "allowed_paths" => {
                    uni_config.file_sandbox.allowed_paths =
                        v.extract::<Vec<std::path::PathBuf>>()?
                }
                _ => unreachable!("nested_config admits only FILE_SANDBOX_CONFIG_KEYS"),
            }
        }
    }
    if let Some(v) = config.get("query_timeout") {
        uni_config.query_timeout = py_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("commit_timeout") {
        uni_config.commit_timeout = py_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("max_query_memory") {
        uni_config.max_query_memory = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("regex_backtrack_limit") {
        uni_config.regex_backtrack_limit = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("max_transaction_memory") {
        uni_config.max_transaction_memory = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("max_compaction_rows") {
        uni_config.max_compaction_rows = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("max_recursive_cte_iterations") {
        uni_config.max_recursive_cte_iterations = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("vector_knn_default_k") {
        uni_config.vector_knn_default_k = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("lance_metadata_cache_bytes") {
        uni_config.lance_metadata_cache_bytes = v.bind(py).extract::<Option<usize>>()?;
    }
    if let Some(v) = config.get("lance_index_cache_bytes") {
        uni_config.lance_index_cache_bytes = v.bind(py).extract::<Option<usize>>()?;
    }
    if let Some(v) = config.get("object_store") {
        for (key, v) in nested_config(py, "object_store", v, OBJECT_STORE_CONFIG_KEYS)? {
            match key.as_str() {
                "connect_timeout" => uni_config.object_store.connect_timeout = py_duration(&v)?,
                "read_timeout" => uni_config.object_store.read_timeout = py_duration(&v)?,
                "write_timeout" => uni_config.object_store.write_timeout = py_duration(&v)?,
                "max_retries" => uni_config.object_store.max_retries = v.extract::<u32>()?,
                "retry_backoff_base" => {
                    uni_config.object_store.retry_backoff_base = py_duration(&v)?
                }
                "retry_backoff_max" => uni_config.object_store.retry_backoff_max = py_duration(&v)?,
                _ => unreachable!("nested_config admits only OBJECT_STORE_CONFIG_KEYS"),
            }
        }
    }
    if let Some(v) = config.get("writer_lease") {
        for (key, v) in nested_config(py, "writer_lease", v, WRITER_LEASE_CONFIG_KEYS)? {
            match key.as_str() {
                "ttl" => uni_config.writer_lease.ttl = py_duration(&v)?,
                "renew_interval" => uni_config.writer_lease.renew_interval = py_duration(&v)?,
                "acquire_grace" => uni_config.writer_lease.acquire_grace = py_duration(&v)?,
                "clock_skew" => uni_config.writer_lease.clock_skew = py_duration(&v)?,
                _ => unreachable!("nested_config admits only WRITER_LEASE_CONFIG_KEYS"),
            }
        }
    }
    if let Some(v) = config.get("index_rebuild") {
        for (key, v) in nested_config(py, "index_rebuild", v, INDEX_REBUILD_CONFIG_KEYS)? {
            match key.as_str() {
                "max_retries" => uni_config.index_rebuild.max_retries = v.extract::<u32>()?,
                "retry_delay" => uni_config.index_rebuild.retry_delay = py_duration(&v)?,
                "worker_check_interval" => {
                    uni_config.index_rebuild.worker_check_interval = py_duration(&v)?
                }
                "growth_trigger_ratio" => {
                    uni_config.index_rebuild.growth_trigger_ratio = v.extract::<f64>()?
                }
                "max_index_age" => {
                    uni_config.index_rebuild.max_index_age = py_optional_duration(&v)?
                }
                "auto_rebuild_enabled" => {
                    uni_config.index_rebuild.auto_rebuild_enabled = v.extract::<bool>()?
                }
                _ => unreachable!("nested_config admits only INDEX_REBUILD_CONFIG_KEYS"),
            }
        }
    }
    if let Some(v) = config.get("strict_schema") {
        uni_config.strict_schema = v.bind(py).extract::<bool>()?;
    }
    if let Some(v) = config.get("defer_embeddings") {
        uni_config.defer_embeddings = v.bind(py).extract::<bool>()?;
    }
    if let Some(v) = config.get("fork_fragment_warn_threshold") {
        uni_config.fork_fragment_warn_threshold = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("tx_id_reservoir_batch") {
        uni_config.tx_id_reservoir_batch = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("async_flush_enabled") {
        uni_config.async_flush_enabled = v.bind(py).extract::<bool>()?;
    }
    if let Some(v) = config.get("max_pending_flushes") {
        uni_config.max_pending_flushes = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("flush_stream_timeout") {
        uni_config.flush_stream_timeout = py_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("read_cut_refresh") {
        uni_config.read_cut_refresh = py_optional_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("drop_fork_drain_timeout") {
        uni_config.drop_fork_drain_timeout = py_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("flush_drain_timeout") {
        uni_config.flush_drain_timeout = py_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("max_forks") {
        uni_config.max_forks = v.bind(py).extract::<Option<usize>>()?;
    }
    if let Some(v) = config.get("fork_default_ttl") {
        uni_config.fork_default_ttl = py_optional_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("fork_sweeper_interval") {
        uni_config.fork_sweeper_interval = py_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("disable_fork_sweeper") {
        uni_config.disable_fork_sweeper = v.bind(py).extract::<bool>()?;
    }
    if let Some(v) = config.get("fork_index_build_threshold") {
        uni_config.fork_index_build_threshold = v.bind(py).extract::<u64>()?;
    }
    if let Some(v) = config.get("fork_index_builder_interval") {
        uni_config.fork_index_builder_interval = py_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("disable_fork_index_builder") {
        uni_config.disable_fork_index_builder = v.bind(py).extract::<bool>()?;
    }
    if let Some(v) = config.get("ssi_enabled") {
        uni_config.ssi_enabled = v.bind(py).extract::<bool>()?;
    }
    if let Some(v) = config.get("ec_flush_interval") {
        uni_config.ec_flush_interval = py_duration(v.bind(py))?;
    }
    if let Some(v) = config.get("ec_flush_threshold") {
        uni_config.ec_flush_threshold = v.bind(py).extract::<usize>()?;
    }
    if let Some(v) = config.get("crdt_decode_mode") {
        let mode = v.bind(py).extract::<String>()?;
        uni_config.crdt_decode_mode = match mode.as_str() {
            "strict" => uni_common::CrdtDecodeMode::Strict,
            "lenient" => uni_common::CrdtDecodeMode::Lenient,
            other => {
                return Err(pyo3::exceptions::PyValueError::new_err(format!(
                    "crdt_decode_mode must be \"strict\" or \"lenient\", got {other:?}"
                )));
            }
        };
    }
    Ok(())
}

/// Convert a SnapshotManifest to a Python SnapshotInfo object.
pub fn snapshot_manifest_to_py(
    _py: Python,
    manifest: uni_common::core::snapshot::SnapshotManifest,
) -> PyResult<crate::types::SnapshotInfo> {
    Ok(crate::types::SnapshotInfo {
        snapshot_id: manifest.snapshot_id,
        name: manifest.name,
        created_at: manifest.created_at.to_rfc3339(),
        version_hwm: manifest.version_high_water_mark,
    })
}

/// Convert an IndexRebuildTask to a Python IndexRebuildTaskInfo object.
pub fn index_rebuild_task_to_py(
    _py: Python,
    task: uni_store::storage::IndexRebuildTask,
) -> PyResult<crate::types::IndexRebuildTaskInfo> {
    let status = format!("{:?}", task.status).to_lowercase();
    Ok(crate::types::IndexRebuildTaskInfo {
        id: task.id,
        label: task.label,
        status,
        created_at: task.created_at.to_rfc3339(),
        started_at: task.started_at.map(|t| t.to_rfc3339()),
        completed_at: task.completed_at.map(|t| t.to_rfc3339()),
        error: task.error,
        retry_count: task.retry_count,
    })
}

/// Convert an IndexDefinition to a Python IndexDefinitionInfo object.
pub fn index_definition_to_py(
    _py: Python,
    idx: uni_common::core::schema::IndexDefinition,
) -> PyResult<crate::types::IndexDefinitionInfo> {
    match idx {
        uni_common::core::schema::IndexDefinition::Scalar(cfg) => {
            Ok(crate::types::IndexDefinitionInfo {
                name: cfg.name,
                index_type: format!("{:?}", cfg.index_type).to_lowercase(),
                label: cfg.label,
                properties: cfg.properties,
                state: format!("{:?}", cfg.metadata.status).to_lowercase(),
            })
        }
        uni_common::core::schema::IndexDefinition::Vector(cfg) => {
            Ok(crate::types::IndexDefinitionInfo {
                name: cfg.name,
                index_type: "vector".to_string(),
                label: cfg.label,
                properties: vec![cfg.property],
                state: format!("{:?}", cfg.metadata.status).to_lowercase(),
            })
        }
        uni_common::core::schema::IndexDefinition::FullText(cfg) => {
            Ok(crate::types::IndexDefinitionInfo {
                name: cfg.name,
                index_type: "fulltext".to_string(),
                label: cfg.label,
                properties: cfg.properties,
                state: format!("{:?}", cfg.metadata.status).to_lowercase(),
            })
        }
        uni_common::core::schema::IndexDefinition::Inverted(cfg) => {
            Ok(crate::types::IndexDefinitionInfo {
                name: cfg.name,
                index_type: "inverted".to_string(),
                label: cfg.label,
                properties: vec![cfg.property],
                state: format!("{:?}", cfg.metadata.status).to_lowercase(),
            })
        }
        uni_common::core::schema::IndexDefinition::JsonFullText(cfg) => {
            Ok(crate::types::IndexDefinitionInfo {
                name: cfg.name,
                index_type: "json_fulltext".to_string(),
                label: cfg.label,
                properties: vec![cfg.column],
                state: format!("{:?}", cfg.metadata.status).to_lowercase(),
            })
        }
        uni_common::core::schema::IndexDefinition::Sparse(cfg) => {
            Ok(crate::types::IndexDefinitionInfo {
                name: cfg.name,
                index_type: "sparse".to_string(),
                label: cfg.label,
                properties: vec![cfg.property],
                state: format!("{:?}", cfg.metadata.status).to_lowercase(),
            })
        }
        _ => Err(PyErr::new::<pyo3::exceptions::PyValueError, _>(
            "Unknown index definition type",
        )),
    }
}

/// Extract a list of (role, content) pairs from Python objects.
///
/// Each element may be a `Message` instance or a dict with exactly the
/// `"role"` and `"content"` keys.
///
/// # Errors
/// `TypeError` for an element of another type or a dict missing a key;
/// `ValueError` for a dict with any other key.
pub fn extract_messages(py: Python, messages: Vec<Py<PyAny>>) -> PyResult<Vec<(String, String)>> {
    messages
        .into_iter()
        .enumerate()
        .map(|(i, obj)| {
            let bound = obj.bind(py);
            // Try as PyMessage instance first
            if let Ok(msg) = bound.extract::<crate::types::PyMessage>() {
                return Ok((msg.role, msg.content));
            }
            // Try as dict: `role` and `content`, and nothing else. A key no
            // model call reads (`name`, `tool_calls`, a typo) is refused, not
            // dropped.
            if let Ok(dict) = bound.cast::<pyo3::types::PyDict>() {
                for key in dict.keys() {
                    let key: String = key.extract().map_err(|_| {
                        pyo3::exceptions::PyTypeError::new_err(format!(
                            "messages[{i}]: dict keys must be strings"
                        ))
                    })?;
                    if key != "role" && key != "content" {
                        return Err(pyo3::exceptions::PyValueError::new_err(format!(
                            "messages[{i}]: unknown key '{key}'; a message dict takes \
                             'role' and 'content' only"
                        )));
                    }
                }
                let role: String = dict
                    .get_item("role")?
                    .ok_or_else(|| {
                        pyo3::exceptions::PyTypeError::new_err(format!(
                            "messages[{}]: dict missing 'role' key",
                            i
                        ))
                    })?
                    .extract()?;
                let content: String = dict
                    .get_item("content")?
                    .ok_or_else(|| {
                        pyo3::exceptions::PyTypeError::new_err(format!(
                            "messages[{}]: dict missing 'content' key",
                            i
                        ))
                    })?
                    .extract()?;
                return Ok((role, content));
            }
            Err(pyo3::exceptions::PyTypeError::new_err(format!(
                "messages[{}]: expected Message or dict, got {}",
                i,
                bound.get_type().name()?
            )))
        })
        .collect()
}

/// Convert a GenerationResult to Python types.
pub fn generation_result_to_py(
    py: Python,
    result: ::uni_db::api::xervo::GenerationResult,
) -> PyResult<crate::types::PyGenerationResult> {
    let usage = result
        .usage
        .map(|u| {
            let tu = crate::types::PyTokenUsage {
                prompt_tokens: u.prompt_tokens,
                completion_tokens: u.completion_tokens,
                total_tokens: u.total_tokens,
            };
            Py::new(py, tu)
        })
        .transpose()?;
    Ok(crate::types::PyGenerationResult {
        text: result.text,
        usage,
    })
}

/// Convert a `DatabaseMetrics` to a Python `PyDatabaseMetrics`.
pub fn database_metrics_to_py(
    _py: Python,
    m: ::uni_db::DatabaseMetrics,
) -> PyResult<crate::types::PyDatabaseMetrics> {
    Ok(crate::types::PyDatabaseMetrics {
        l0_mutation_count: m.l0_mutation_count,
        l0_estimated_size_bytes: m.l0_estimated_size_bytes,
        schema_version: m.schema_version,
        uptime_secs: m.uptime.as_secs_f64(),
        active_sessions: m.active_sessions,
        l1_run_count: m.l1_run_count,
        write_throttle_pressure: m.write_throttle_pressure.value(),
        write_throttle_waits: m.write_throttle_waits,
        write_throttle_wait_time_secs: m.write_throttle_wait_time.as_secs_f64(),
        writes_stalled: m.writes_stalled,
        compaction_in_progress: m.compaction_status.compaction_in_progress,
        wal_size_bytes: m.wal_size_bytes,
        wal_lsn: m.wal_lsn,
        total_queries: m.total_queries,
        total_commits: m.total_commits,
        storage_metadata_cache_bytes: m.storage_metadata_cache_bytes,
        storage_index_cache_bytes: m.storage_index_cache_bytes,
        adjacency_cache_bytes: m.adjacency_cache_bytes,
        adjacency_cache_max_bytes: m.adjacency_cache_max_bytes,
        adjacency_cache_evictions: m.adjacency_cache_evictions,
        adjacency_cache_warms: m.adjacency_cache_warms,
        adjacency_cache_oversize_admissions: m.adjacency_cache_oversize_admissions,
        adjacency_overlay_bytes: m.adjacency_overlay_bytes,
        adjacency_shadow_bytes: m.adjacency_shadow_bytes,
        property_cache_bytes: m.property_cache_bytes,
    })
}

/// Convert a `&UniConfig` to a Python dict.
pub fn uni_config_to_py(py: Python, config: &uni_common::UniConfig) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("cache_size", config.cache_size)?;
    dict.set_item("parallelism", config.parallelism)?;
    dict.set_item("batch_size", config.batch_size)?;
    dict.set_item("execution_batch_size", config.execution_batch_size)?;
    dict.set_item("max_frontier_size", config.max_frontier_size)?;
    dict.set_item("auto_flush_threshold", config.auto_flush_threshold)?;
    dict.set_item("commit_channel_capacity", config.commit_channel_capacity)?;
    dict.set_item(
        "auto_flush_interval",
        config.auto_flush_interval.map(|d| d.as_secs_f64()),
    )?;
    dict.set_item("auto_flush_min_mutations", config.auto_flush_min_mutations)?;
    dict.set_item("wal_enabled", config.wal_enabled)?;
    let nested = PyDict::new(py);
    nested.set_item("enabled", config.compaction.enabled)?;
    nested.set_item("max_l1_runs", config.compaction.max_l1_runs)?;
    nested.set_item("max_l1_size_bytes", config.compaction.max_l1_size_bytes)?;
    nested.set_item("max_l1_age", config.compaction.max_l1_age.as_secs_f64())?;
    nested.set_item(
        "check_interval",
        config.compaction.check_interval.as_secs_f64(),
    )?;
    #[expect(
        deprecated,
        reason = "round-trips the deprecated field until it is removed"
    )]
    let worker_threads = config.compaction.worker_threads;
    nested.set_item("worker_threads", worker_threads)?;
    nested.set_item(
        "frozen_segments_compact_threshold",
        config.compaction.frozen_segments_compact_threshold,
    )?;
    nested.set_item(
        "version_retention",
        config.compaction.version_retention.as_secs_f64(),
    )?;
    dict.set_item("compaction", nested)?;
    let nested = PyDict::new(py);
    nested.set_item("soft_limit", config.throttle.soft_limit)?;
    nested.set_item("hard_limit", config.throttle.hard_limit)?;
    nested.set_item("base_delay", config.throttle.base_delay.as_secs_f64())?;
    dict.set_item("throttle", nested)?;
    let nested = PyDict::new(py);
    nested.set_item("enabled", config.file_sandbox.enabled)?;
    nested.set_item(
        "allowed_paths",
        config
            .file_sandbox
            .allowed_paths
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect::<Vec<_>>(),
    )?;
    dict.set_item("file_sandbox", nested)?;
    dict.set_item("query_timeout", config.query_timeout.as_secs_f64())?;
    dict.set_item("commit_timeout", config.commit_timeout.as_secs_f64())?;
    dict.set_item("max_query_memory", config.max_query_memory)?;
    dict.set_item("regex_backtrack_limit", config.regex_backtrack_limit)?;
    dict.set_item("max_transaction_memory", config.max_transaction_memory)?;
    dict.set_item("max_compaction_rows", config.max_compaction_rows)?;
    dict.set_item(
        "max_recursive_cte_iterations",
        config.max_recursive_cte_iterations,
    )?;
    dict.set_item("vector_knn_default_k", config.vector_knn_default_k)?;
    dict.set_item(
        "lance_metadata_cache_bytes",
        config.lance_metadata_cache_bytes,
    )?;
    dict.set_item("lance_index_cache_bytes", config.lance_index_cache_bytes)?;
    let nested = PyDict::new(py);
    nested.set_item(
        "connect_timeout",
        config.object_store.connect_timeout.as_secs_f64(),
    )?;
    nested.set_item(
        "read_timeout",
        config.object_store.read_timeout.as_secs_f64(),
    )?;
    nested.set_item(
        "write_timeout",
        config.object_store.write_timeout.as_secs_f64(),
    )?;
    nested.set_item("max_retries", config.object_store.max_retries)?;
    nested.set_item(
        "retry_backoff_base",
        config.object_store.retry_backoff_base.as_secs_f64(),
    )?;
    nested.set_item(
        "retry_backoff_max",
        config.object_store.retry_backoff_max.as_secs_f64(),
    )?;
    dict.set_item("object_store", nested)?;
    let nested = PyDict::new(py);
    nested.set_item("ttl", config.writer_lease.ttl.as_secs_f64())?;
    nested.set_item(
        "renew_interval",
        config.writer_lease.renew_interval.as_secs_f64(),
    )?;
    nested.set_item(
        "acquire_grace",
        config.writer_lease.acquire_grace.as_secs_f64(),
    )?;
    nested.set_item("clock_skew", config.writer_lease.clock_skew.as_secs_f64())?;
    dict.set_item("writer_lease", nested)?;
    dict.set_item(
        "read_cut_refresh",
        config.read_cut_refresh.map(|d| d.as_secs_f64()),
    )?;
    let nested = PyDict::new(py);
    nested.set_item("max_retries", config.index_rebuild.max_retries)?;
    nested.set_item(
        "retry_delay",
        config.index_rebuild.retry_delay.as_secs_f64(),
    )?;
    nested.set_item(
        "worker_check_interval",
        config.index_rebuild.worker_check_interval.as_secs_f64(),
    )?;
    nested.set_item(
        "growth_trigger_ratio",
        config.index_rebuild.growth_trigger_ratio,
    )?;
    nested.set_item(
        "max_index_age",
        config.index_rebuild.max_index_age.map(|d| d.as_secs_f64()),
    )?;
    nested.set_item(
        "auto_rebuild_enabled",
        config.index_rebuild.auto_rebuild_enabled,
    )?;
    dict.set_item("index_rebuild", nested)?;
    dict.set_item("strict_schema", config.strict_schema)?;
    dict.set_item("defer_embeddings", config.defer_embeddings)?;
    dict.set_item(
        "fork_fragment_warn_threshold",
        config.fork_fragment_warn_threshold,
    )?;
    dict.set_item("tx_id_reservoir_batch", config.tx_id_reservoir_batch)?;
    dict.set_item("async_flush_enabled", config.async_flush_enabled)?;
    dict.set_item("max_pending_flushes", config.max_pending_flushes)?;
    dict.set_item(
        "flush_stream_timeout",
        config.flush_stream_timeout.as_secs_f64(),
    )?;
    dict.set_item(
        "drop_fork_drain_timeout",
        config.drop_fork_drain_timeout.as_secs_f64(),
    )?;
    dict.set_item(
        "flush_drain_timeout",
        config.flush_drain_timeout.as_secs_f64(),
    )?;
    dict.set_item("max_forks", config.max_forks)?;
    dict.set_item(
        "fork_default_ttl",
        config.fork_default_ttl.map(|d| d.as_secs_f64()),
    )?;
    dict.set_item(
        "fork_sweeper_interval",
        config.fork_sweeper_interval.as_secs_f64(),
    )?;
    dict.set_item("disable_fork_sweeper", config.disable_fork_sweeper)?;
    dict.set_item(
        "fork_index_build_threshold",
        config.fork_index_build_threshold,
    )?;
    dict.set_item(
        "fork_index_builder_interval",
        config.fork_index_builder_interval.as_secs_f64(),
    )?;
    dict.set_item(
        "disable_fork_index_builder",
        config.disable_fork_index_builder,
    )?;
    dict.set_item("ssi_enabled", config.ssi_enabled)?;
    dict.set_item("ec_flush_interval", config.ec_flush_interval.as_secs_f64())?;
    dict.set_item("ec_flush_threshold", config.ec_flush_threshold)?;
    dict.set_item(
        "crdt_decode_mode",
        match config.crdt_decode_mode {
            uni_common::CrdtDecodeMode::Strict => "strict",
            uni_common::CrdtDecodeMode::Lenient => "lenient",
        },
    )?;
    Ok(dict.into())
}

// ============================================================================
// Phase 4b — fork helpers
// ============================================================================

/// Convert a `chrono::DateTime<Utc>` to a Python `datetime.datetime`
/// in the UTC timezone. Mirrors the existing `TemporalValue::DateTime`
/// converter above but takes a `chrono` value directly so non-Value
/// call sites (like `ForkInfo.created_at`) stay readable.
pub fn utc_datetime_to_py<'py>(
    py: Python<'py>,
    dt: chrono::DateTime<chrono::Utc>,
) -> PyResult<Bound<'py, PyAny>> {
    let datetime_module = py.import("datetime")?;
    let tz_class = datetime_module.getattr("timezone")?;
    let utc = tz_class.getattr("utc")?;
    let dt_class = datetime_module.getattr("datetime")?;
    let secs = dt.timestamp();
    let micros = dt.timestamp_subsec_micros() as f64 / 1_000_000.0;
    let result = dt_class.call_method1("fromtimestamp", (secs as f64 + micros, utc))?;
    Ok(result)
}

/// Convert a Python `datetime.timedelta` to a `std::time::Duration`.
/// Used by `ForkBuilder.ttl(...)` and the fork-related `UniConfig` fields.
/// Negative timedeltas error.
pub fn py_timedelta_to_duration(obj: &Bound<'_, PyAny>) -> PyResult<std::time::Duration> {
    let total_secs: f64 = obj.call_method0("total_seconds")?.extract().map_err(|e| {
        crate::exceptions::UniInvalidArgumentError::new_err(format!(
            "expected datetime.timedelta or compatible duration: {e}"
        ))
    })?;
    if total_secs < 0.0 {
        return Err(crate::exceptions::UniInvalidArgumentError::new_err(
            "timedelta must be non-negative",
        ));
    }
    duration_from_seconds(total_secs)
}

/// Build the `(input, options)` values for an NLP extraction call from the
/// Python arguments, so the bindings share the Cypher procedures' parser.
#[allow(clippy::too_many_arguments)]
pub fn nlp_call_args(
    py: Python,
    input: &Py<PyAny>,
    alias: Option<String>,
    relations: Option<Py<PyAny>>,
    entity_types: Option<Py<PyAny>>,
    schema: Option<Py<PyAny>>,
    top_per_pair: Option<Py<PyAny>>,
    rel_offsets: Option<Py<PyAny>>,
) -> PyResult<(Value, Value)> {
    let input = py_object_to_value(py, input)?;
    let mut options: HashMap<String, Value> = HashMap::new();
    // `alias=None` means the default, which the options parser applies.
    if let Some(alias) = alias {
        options.insert("alias".to_string(), Value::String(alias));
    }
    // Values go through as given, so the shared options parser reports a bad
    // one (a negative `top_per_pair`, say) as UniInvalidArgumentError rather
    // than PyO3 raising a conversion error first.
    for (key, value) in [
        ("relations", relations),
        ("entity_types", entity_types),
        ("schema", schema),
        ("top_per_pair", top_per_pair),
        ("rel_offsets", rel_offsets),
    ] {
        if let Some(v) = value {
            options.insert(key.to_string(), py_object_to_value(py, &v)?);
        }
    }
    Ok((input, Value::Map(options)))
}

/// The `uni.nlp.words` / `uni.nlp.sentences` arguments as Cypher values.
pub fn nlp_analyze_args(
    py: Python,
    input: &Py<PyAny>,
    alias: Option<String>,
) -> PyResult<(Value, Value)> {
    let input = py_object_to_value(py, input)?;
    let mut options: HashMap<String, Value> = HashMap::new();
    if let Some(alias) = alias {
        options.insert("alias".to_string(), Value::String(alias));
    }
    Ok((input, Value::Map(options)))
}

/// Convert an analysed word into its Python data class.
pub fn analyzed_word_to_py(w: ::uni_db::api::xervo::AnalyzedWord) -> crate::types::PyAnalyzedWord {
    crate::types::PyAnalyzedWord {
        doc: w.doc,
        window: w.window,
        sentence: w.sentence,
        word: w.word,
        text: w.text,
        start: w.start,
        end: w.end,
        turn: w.turn,
        speaker: w.speaker,
        pos: w.pos,
        morph: w.morph,
        lemma: w.lemma,
        head: w.head,
        deprel: w.deprel,
        model_alias: w.model_alias,
        model_id: w.model_id,
    }
}

/// Convert an analysed sentence into its Python data class.
pub fn analyzed_sentence_to_py(
    s: ::uni_db::api::xervo::AnalyzedSentence,
) -> crate::types::PyAnalyzedSentence {
    crate::types::PyAnalyzedSentence {
        doc: s.doc,
        window: s.window,
        sentence: s.sentence,
        text: s.text,
        start: s.start,
        end: s.end,
        turn: s.turn,
        speaker: s.speaker,
        sentiment: s.sentiment,
        acts: s.acts,
        act_scores: s.act_scores,
        whole: s.whole,
        model_alias: s.model_alias,
        model_id: s.model_id,
    }
}

/// Convert an extracted fact into its Python data class.
pub fn extracted_fact_to_py(
    f: ::uni_db::api::xervo::ExtractedFact,
) -> crate::types::PyExtractedFact {
    crate::types::PyExtractedFact {
        doc: f.doc,
        window: f.window,
        head: f.head,
        head_text: f.head_text,
        head_type: f.head_type,
        head_speaker: f.head_speaker,
        head_start: f.head_start,
        head_end: f.head_end,
        head_turn: f.head_turn,
        relation: f.relation,
        tail: f.tail,
        tail_text: f.tail_text,
        tail_type: f.tail_type,
        tail_speaker: f.tail_speaker,
        tail_start: f.tail_start,
        tail_end: f.tail_end,
        tail_turn: f.tail_turn,
        polarity: f.polarity,
        modality: f.modality,
        holder: f.holder,
        time: f.time,
        margin: f.margin,
        confidence: f.confidence,
        model_alias: f.model_alias,
        model_id: f.model_id,
    }
}

/// Convert an extracted entity into its Python data class.
pub fn extracted_entity_to_py(
    e: ::uni_db::api::xervo::ExtractedEntity,
) -> crate::types::PyExtractedEntity {
    crate::types::PyExtractedEntity {
        doc: e.doc,
        window: e.window,
        entity: e.entity,
        text: e.text,
        entity_type: e.entity_type,
        speaker: e.speaker,
        mentions: e.mentions,
        mention_starts: e.mention_starts,
        mention_ends: e.mention_ends,
        mention_turns: e.mention_turns,
        model_alias: e.model_alias,
        model_id: e.model_id,
    }
}

#[cfg(test)]
mod value_to_py_coverage {
    use super::*;

    /// A `WriteLease::Custom` must not report to Python as `Local`.
    ///
    /// The catch-all used to map it there, so a lease that *is* externally
    /// coordinated described itself as "no external coordination" — the one
    /// answer a caller inspecting the lease is trying to avoid. This needs no
    /// interpreter (see the note below): `write_lease_to_py` returns a plain
    /// struct, and only reading it from Python would require one.
    #[test]
    fn a_custom_write_lease_does_not_report_as_local() {
        use ::uni_db::api::multi_agent::{LeaseGuard, WriteLease, WriteLeaseProvider};

        struct Dummy;
        #[async_trait::async_trait]
        impl WriteLeaseProvider for Dummy {
            async fn acquire(&self) -> uni_common::Result<LeaseGuard> {
                unreachable!("the mapping never runs the provider")
            }
            async fn heartbeat(&self, _g: &LeaseGuard) -> uni_common::Result<()> {
                unreachable!()
            }
            async fn release(&self, _g: LeaseGuard) -> uni_common::Result<()> {
                unreachable!()
            }
        }

        let custom = write_lease_to_py(&WriteLease::Custom(Box::new(Dummy)));
        assert!(
            matches!(custom.variant, crate::types::WriteLeaseVariant::Custom),
            "a custom lease mapped to {:?}",
            custom.variant
        );

        // The two that were already right stay right.
        assert!(matches!(
            write_lease_to_py(&WriteLease::Local).variant,
            crate::types::WriteLeaseVariant::Local
        ));
        assert!(matches!(
            write_lease_to_py(&WriteLease::DynamoDB { table: "t".into() }).variant,
            crate::types::WriteLeaseVariant::DynamoDB { .. }
        ));
    }

    /// A Rust-side exhaustiveness test is not possible here: the crate builds
    /// with pyo3's `extension-module`, so libpython is not linked and
    /// `Python::initialize()` is unavailable in a unit test. Coverage of the
    /// conversion itself lives in `tests/test_value_conversion.py`, which runs
    /// under a real interpreter.
    ///
    /// What is testable without Python is that the new error path stays bounded
    /// — a vector-shaped variant would otherwise paste kilobytes into the
    /// exception message.
    #[test]
    fn variant_debug_is_truncated() {
        let big = Value::Vector(vec![1.234_567; 4096]);
        let rendered = truncated_variant_debug(&big);
        assert!(
            rendered.len() < 200,
            "error text must stay bounded, got {} bytes",
            rendered.len()
        );
        assert!(rendered.contains("bytes total"));
    }

    #[test]
    fn short_variant_debug_is_left_alone() {
        let small = Value::Int(7);
        assert_eq!(truncated_variant_debug(&small), "Int(7)");
    }
}
