// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The dates, times and durations of the Python API.
//!
//! The conversion of a value is [`uni_plugin_pyo3::temporal`]'s, which Python
//! plugins use too. The types for what Python's own cannot hold are written in
//! Python, in `uni_db/_temporal.py`: with the stable ABI of Python 3.10, a
//! native class cannot extend `datetime` or `timedelta`.

// Rust guideline compliant

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use uni_common::datetime::{CypherDuration, parse_duration};
use uni_common::value::TemporalValue;

pub(crate) use uni_plugin_pyo3::temporal::temporal_from_py;

/// Converts a temporal value to the Python object a query returns for it.
///
/// # Errors
///
/// Fails if Python's `datetime` module does, or the value is no valid interval.
pub(crate) fn temporal_to_py(py: Python<'_>, value: &TemporalValue) -> PyResult<Py<PyAny>> {
    if let TemporalValue::Btic { lo, hi, meta } = value {
        let inner = uni_common::uni_btic::Btic::new(*lo, *hi, *meta)
            .map_err(|e| PyValueError::new_err(format!("invalid BTIC: {e}")))?;
        return Ok(Py::new(py, crate::btic::PyBtic { inner })?.into_any());
    }
    uni_plugin_pyo3::temporal::temporal_to_py(py, value).map(Bound::unbind)
}

/// The ISO 8601 text of a duration, for `uni_db/_temporal.py`.
#[pyfunction]
#[pyo3(name = "_duration_to_text")]
pub(crate) fn duration_to_text(months: i64, days: i64, nanos: i64) -> String {
    CypherDuration::new(months, days, nanos).to_iso8601()
}

/// The months, days and nanoseconds of ISO 8601 text, for the same.
#[pyfunction]
#[pyo3(name = "_duration_from_text")]
pub(crate) fn duration_from_text(text: &str) -> PyResult<(i64, i64, i64)> {
    let read = parse_duration(text).map_err(|e| PyValueError::new_err(e.to_string()))?;
    Ok((read.months, read.days, read.nanos))
}

/// An instant as a `datetime.datetime` in UTC.
///
/// # Errors
///
/// Fails for a year past 9999.
pub(crate) fn utc_datetime_to_py(
    py: Python<'_>,
    at: chrono::DateTime<chrono::Utc>,
) -> PyResult<Bound<'_, PyAny>> {
    uni_plugin_pyo3::temporal::utc_from_micros(py, at.timestamp_micros())
}

/// The instant that many seconds after 1970 began.
///
/// # Errors
///
/// A `ValueError` for a number that is not finite or past the last instant.
pub(crate) fn instant_from_seconds(seconds: f64) -> PyResult<chrono::DateTime<chrono::Utc>> {
    let refused = || PyValueError::new_err(format!("Invalid timestamp: {seconds}"));
    // Past 2^53 a float skips seconds, and no instant is that far.
    if !seconds.is_finite() || seconds.abs() > 9_007_199_254_740_992.0 {
        return Err(refused());
    }
    // Rounded down, so that the part of a second counts forward before 1970 too.
    let whole = seconds.floor();
    let nanos = ((seconds - whole) * 1e9) as u32;
    chrono::DateTime::from_timestamp(whole as i64, nanos).ok_or_else(refused)
}
