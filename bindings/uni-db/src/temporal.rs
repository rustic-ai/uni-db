// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Dates, times and durations between Python and the engine.
//!
//! Python counts microseconds, starts its years at 1 and has no duration with
//! months. A value that one of Python's own types holds exactly becomes that
//! type; any other becomes a [`PyTemporal`] or a [`PyDuration`], which hold
//! every value of the engine. Nothing is rounded unless the caller asks for it.

// Rust guideline compliant

use ::uni_db::Value;
use pyo3::exceptions::{PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use uni_common::datetime::{
    CypherDuration, MAX_DATETIME, MIN_DATETIME, TemporalParts, TimezoneInfo, datetime_value,
    epoch_days, local_datetime_value, nanos_of_day, parse_duration, parse_timezone,
};
use uni_common::value::{TemporalType, TemporalValue};

const NANOS_PER_MICRO: i64 = 1_000;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
const NANOS_PER_DAY: i64 = 86_400 * NANOS_PER_SECOND;

/// `datetime.date(1970, 1, 1).toordinal()`.
const EPOCH_ORDINAL: i64 = 719_163;

/// A date, time or datetime, in every range and precision the database has.
///
/// A query returns Python's own ``date``, ``time`` or ``datetime`` where that
/// holds the value exactly, and a ``Temporal`` where it does not: for
/// nanoseconds, for years past 9999, and for a zone this Python has no data
/// for. Two are equal when their type, clock, offset and zone are.
///
/// Construct from text or from a value of Python's own::
///
///     Temporal("2024-05-06T12:30:00.123456789+02:00[Europe/Paris]")
///     Temporal("12:30:00.000000001")
///     Temporal(datetime.date(2024, 5, 6))
#[pyclass(name = "Temporal", frozen, eq, hash, from_py_object)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PyTemporal {
    /// Never a duration or an interval.
    inner: TemporalValue,
}

/// A duration of months, days and nanoseconds, each counted on its own.
///
/// A query returns ``datetime.timedelta`` for a duration of days and less than
/// a day of whole microseconds, both of one sign, and a ``Duration`` for any
/// other: a month has no fixed number of days, and 24 hours are not a day to
/// the database.
///
/// Construct from ISO 8601 text or from a ``timedelta``::
///
///     Duration("P1M2DT3H")
///     Duration(datetime.timedelta(hours=1))
///     Duration.from_parts(months=1, nanoseconds=1)
#[pyclass(name = "Duration", frozen, eq, hash, from_py_object)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PyDuration {
    /// Always a `TemporalValue::Duration`.
    inner: TemporalValue,
}

#[pymethods]
impl PyTemporal {
    /// Read a value from ISO 8601 text or from Python's own types.
    #[new]
    fn new(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        if let Ok(text) = value.extract::<String>() {
            return Ok(Self {
                inner: temporal_from_text(&text)?,
            });
        }
        match temporal_from_py(value)? {
            Some(inner) if !matches!(inner, TemporalValue::Duration { .. }) => Ok(Self { inner }),
            _ => Err(PyTypeError::new_err(format!(
                "expected a str, date, time, datetime or Temporal, got {}",
                value.get_type().name()?
            ))),
        }
    }

    /// The type in the database: "DATE", "LOCAL TIME", "TIME",
    /// "LOCAL DATETIME" or "DATETIME".
    #[getter]
    fn kind(&self) -> &'static str {
        match self.inner.temporal_type() {
            TemporalType::Date => "DATE",
            TemporalType::LocalTime => "LOCAL TIME",
            TemporalType::Time => "TIME",
            TemporalType::LocalDateTime => "LOCAL DATETIME",
            TemporalType::DateTime => "DATETIME",
            // Neither is ever built into this type.
            TemporalType::Duration => "DURATION",
            TemporalType::Btic => "BTIC",
        }
    }

    /// The year, or None for a time.
    #[getter]
    fn year(&self) -> Option<i64> {
        self.inner.year()
    }

    /// The month, 1 to 12, or None for a time.
    #[getter]
    fn month(&self) -> Option<i64> {
        self.inner.month()
    }

    /// The day of the month, or None for a time.
    #[getter]
    fn day(&self) -> Option<i64> {
        self.inner.day()
    }

    /// The hour, or None for a date.
    #[getter]
    fn hour(&self) -> Option<i64> {
        self.inner.hour()
    }

    /// The minute, or None for a date.
    #[getter]
    fn minute(&self) -> Option<i64> {
        self.inner.minute()
    }

    /// The second, or None for a date.
    #[getter]
    fn second(&self) -> Option<i64> {
        self.inner.second()
    }

    /// The nanoseconds since the last second, or None for a date.
    #[getter]
    fn nanosecond(&self) -> Option<u32> {
        use chrono::Timelike;

        self.inner.to_time().map(|time| time.nanosecond())
    }

    /// The seconds east of UTC, or None for a value without a zone.
    #[getter]
    fn offset_seconds(&self) -> Option<i32> {
        match self.inner {
            TemporalValue::Time { offset_seconds, .. }
            | TemporalValue::DateTime { offset_seconds, .. } => Some(offset_seconds),
            _ => None,
        }
    }

    /// The name of the time zone, or None without one.
    #[getter]
    fn timezone(&self) -> Option<&str> {
        match &self.inner {
            TemporalValue::DateTime { timezone_name, .. } => timezone_name.as_deref(),
            _ => None,
        }
    }

    /// The value as Python's own date, time or datetime.
    ///
    /// Raises ``ValueError`` where that would lose something. With
    /// ``lossy=True`` it drops what is left of a microsecond, and puts the
    /// offset in the place of a zone Python has no data for. A year past 9999
    /// raises ``OverflowError`` either way.
    #[pyo3(signature = (*, lossy = false))]
    fn to_python<'py>(&self, py: Python<'py>, lossy: bool) -> PyResult<Bound<'py, PyAny>> {
        if let Some(own) = own_type(py, &self.inner, lossy)? {
            return Ok(own);
        }
        Err(match self.inner {
            TemporalValue::Date { .. } => PyOverflowError::new_err(format!(
                "{} is outside the years of a datetime.date (1 to 9999)",
                self.inner
            )),
            _ => PyValueError::new_err(format!(
                "Python's own type cannot hold {} exactly; pass lossy=True to round it down",
                self.inner
            )),
        })
    }

    fn __repr__(&self) -> String {
        format!("Temporal(\"{}\")", self.inner)
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }
}

#[pymethods]
impl PyDuration {
    /// Read a duration from ISO 8601 text or from a ``timedelta``.
    #[new]
    fn new(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        if let Ok(text) = value.extract::<String>() {
            let read = parse_duration(&text).map_err(|e| PyValueError::new_err(e.to_string()))?;
            return Ok(Self::of(&read));
        }
        match temporal_from_py(value)? {
            Some(inner @ TemporalValue::Duration { .. }) => Ok(Self { inner }),
            _ => Err(PyTypeError::new_err(format!(
                "expected a str, timedelta or Duration, got {}",
                value.get_type().name()?
            ))),
        }
    }

    /// Create a duration from its three counts.
    #[staticmethod]
    #[pyo3(signature = (*, months = 0, days = 0, nanoseconds = 0))]
    fn from_parts(months: i64, days: i64, nanoseconds: i64) -> Self {
        Self::of(&CypherDuration::new(months, days, nanoseconds))
    }

    /// The months.
    #[getter]
    fn months(&self) -> i64 {
        self.parts().months
    }

    /// The days, beside the months.
    #[getter]
    fn days(&self) -> i64 {
        self.parts().days
    }

    /// The nanoseconds, beside the months and the days.
    #[getter]
    fn nanoseconds(&self) -> i64 {
        self.parts().nanos
    }

    /// The length as a ``timedelta``, with 24 hours to a day.
    ///
    /// Raises ``ValueError`` for a duration with months, whose length depends
    /// on the date it is added to, and for one with a part of a microsecond;
    /// ``OverflowError`` for one a ``timedelta`` is too short for.
    fn to_timedelta<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let CypherDuration {
            months,
            days,
            nanos,
        } = self.parts();
        if months != 0 {
            return Err(PyValueError::new_err(format!(
                "{} has months, whose length depends on the date they are added to",
                self.inner
            )));
        }
        if nanos % NANOS_PER_MICRO != 0 {
            return Err(PyValueError::new_err(format!(
                "{} has a part of a microsecond, which a timedelta cannot hold",
                self.inner
            )));
        }
        timedelta(py, days, nanos / NANOS_PER_MICRO)
    }

    /// The length in seconds, as of a ``timedelta``.
    ///
    /// Raises as ``to_timedelta`` does.
    fn total_seconds(&self, py: Python<'_>) -> PyResult<f64> {
        self.to_timedelta(py)?
            .call_method0("total_seconds")?
            .extract()
    }

    fn __repr__(&self) -> String {
        format!("Duration(\"{}\")", self.inner)
    }

    fn __str__(&self) -> String {
        self.inner.to_string()
    }
}

impl PyDuration {
    fn of(duration: &CypherDuration) -> Self {
        Self {
            inner: TemporalValue::Duration {
                months: duration.months,
                days: duration.days,
                nanos: duration.nanos,
            },
        }
    }

    fn parts(&self) -> CypherDuration {
        match self.inner {
            TemporalValue::Duration {
                months,
                days,
                nanos,
            } => CypherDuration::new(months, days, nanos),
            _ => unreachable!("a Duration is built of nothing else"),
        }
    }
}

/// The value `text` spells, of the type its parts make it.
fn temporal_from_text(text: &str) -> PyResult<TemporalValue> {
    let refused = |e: anyhow::Error| PyValueError::new_err(e.to_string());
    let read = TemporalParts::parse(text).map_err(refused)?;
    let value = match (read.date, read.time, read.zone) {
        (Some(date), None, None) => {
            return Ok(TemporalValue::Date {
                days_since_epoch: epoch_days(date),
            });
        }
        (None, Some(time), None) => {
            return Ok(TemporalValue::LocalTime {
                nanos_since_midnight: nanos_of_day(time),
            });
        }
        (None, Some(time), Some(TimezoneInfo::FixedOffset(offset))) => {
            return Ok(TemporalValue::Time {
                nanos_since_midnight: nanos_of_day(time),
                offset_seconds: offset.local_minus_utc(),
            });
        }
        (Some(date), Some(time), None) => local_datetime_value(date.and_time(time)),
        (Some(date), Some(time), zone) => {
            datetime_value(date.and_time(time), zone.as_ref()).map_err(refused)?
        }
        _ => {
            return Err(PyValueError::new_err(format!(
                "{text:?} is no date, time or datetime: a zone needs a date and a time"
            )));
        }
    };
    match value {
        Value::Temporal(temporal) => Ok(temporal),
        _ => Err(out_of_range(text)),
    }
}

/// The refusal of a datetime no nanosecond count can hold.
fn out_of_range(datetime: impl std::fmt::Display) -> PyErr {
    PyOverflowError::new_err(format!(
        "datetime {datetime} is outside the supported range ({MIN_DATETIME} to {MAX_DATETIME})"
    ))
}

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
    if let Some(own) = own_type(py, value, false)? {
        return Ok(own.unbind());
    }
    let inner = value.clone();
    Ok(if matches!(value, TemporalValue::Duration { .. }) {
        Py::new(py, PyDuration { inner })?.into_any()
    } else {
        Py::new(py, PyTemporal { inner })?.into_any()
    })
}

/// `value` as Python's own type, or `None` if that cannot hold it.
///
/// With `lossy`, what is left of a microsecond is dropped, and an offset takes
/// the place of a zone Python has no data for.
fn own_type<'py>(
    py: Python<'py>,
    value: &TemporalValue,
    lossy: bool,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    let module = py.import("datetime")?;
    // Rounded down, so that a time stays inside its day.
    let micros = |nanos: i64| {
        (lossy || nanos % NANOS_PER_MICRO == 0).then(|| nanos.div_euclid(NANOS_PER_MICRO))
    };
    match value {
        TemporalValue::Date { days_since_epoch } => {
            let ordinal = EPOCH_ORDINAL + i64::from(*days_since_epoch);
            held(
                module
                    .getattr("date")?
                    .call_method1("fromordinal", (ordinal,)),
            )
        }
        TemporalValue::LocalTime {
            nanos_since_midnight,
        } => micros(*nanos_since_midnight)
            .map(|micros| time(&module, micros, None))
            .transpose(),
        TemporalValue::Time {
            nanos_since_midnight,
            offset_seconds,
        } => micros(*nanos_since_midnight)
            .map(|micros| {
                time(
                    &module,
                    micros,
                    Some(fixed_zone(py, *offset_seconds, None)?),
                )
            })
            .transpose(),
        TemporalValue::LocalDateTime { nanos_since_epoch } => micros(*nanos_since_epoch)
            .map(|micros| after_epoch(py, micros, None))
            .transpose(),
        TemporalValue::DateTime {
            nanos_since_epoch,
            offset_seconds,
            timezone_name,
        } => {
            let Some(micros) = micros(*nanos_since_epoch) else {
                return Ok(None);
            };
            let utc = after_epoch(
                py,
                micros,
                Some(module.getattr("timezone")?.getattr("utc")?),
            )?;
            let at = |zone: Bound<'py, PyAny>| utc.call_method1("astimezone", (zone,));
            let Some(name) = timezone_name else {
                return at(fixed_zone(py, *offset_seconds, None)?).map(Some);
            };
            // A name that is no zone's is a label, as Python's own offsets
            // have: earlier versions stored `tzname()`.
            if parse_timezone(name).is_err() {
                return at(fixed_zone(py, *offset_seconds, Some(name))?).map(Some);
            }
            let zoned = py
                .import("zoneinfo")
                .and_then(|zones| zones.getattr("ZoneInfo")?.call1((name,)))
                .and_then(at);
            match zoned {
                // The rules this Python has may give the zone another offset.
                Ok(zoned) if utc_offset_seconds(&zoned)? == *offset_seconds => Ok(Some(zoned)),
                _ if lossy => at(fixed_zone(py, *offset_seconds, None)?).map(Some),
                _ => Ok(None),
            }
        }
        TemporalValue::Duration {
            months,
            days,
            nanos,
        } => {
            // A `timedelta` turns 24 hours into a day and gives every part the
            // sign of its days: only one it leaves alone reads back the same.
            let kept = *months == 0
                && nanos % NANOS_PER_MICRO == 0
                && (-NANOS_PER_DAY < *nanos && *nanos < NANOS_PER_DAY)
                && days.signum() * nanos.signum() >= 0;
            if !kept {
                return Ok(None);
            }
            held(timedelta(py, *days, nanos / NANOS_PER_MICRO))
        }
        TemporalValue::Btic { .. } => Ok(None),
    }
}

/// The object made, or `None` if its type refused the value as out of range.
fn held(made: PyResult<Bound<'_, PyAny>>) -> PyResult<Option<Bound<'_, PyAny>>> {
    match made {
        Ok(object) => Ok(Some(object)),
        Err(e) => Python::attach(|py| {
            // `date.fromordinal` raises either, by how far out it is.
            (e.is_instance_of::<PyOverflowError>(py) || e.is_instance_of::<PyValueError>(py))
                .then_some(None)
                .ok_or(e)
        }),
    }
}

/// A `datetime.time`, `micros` after midnight.
fn time<'py>(
    module: &Bound<'py, PyModule>,
    micros: i64,
    zone: Option<Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let seconds = micros / 1_000_000;
    module.getattr("time")?.call1((
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60,
        micros % 1_000_000,
        zone,
    ))
}

/// A `datetime.timedelta`, exactly.
fn timedelta(py: Python<'_>, days: i64, micros: i64) -> PyResult<Bound<'_, PyAny>> {
    py.import("datetime")?
        .getattr("timedelta")?
        .call1((days, 0, micros))
}

/// A `datetime.timezone`, `seconds` east of UTC.
fn fixed_zone<'py>(
    py: Python<'py>,
    seconds: i32,
    label: Option<&str>,
) -> PyResult<Bound<'py, PyAny>> {
    let offset = timedelta(py, 0, i64::from(seconds) * 1_000_000)?;
    let zone = py.import("datetime")?.getattr("timezone")?;
    match label {
        Some(label) => zone.call1((offset, label)),
        None => zone.call1((offset,)),
    }
}

/// The `datetime.datetime` that many microseconds after 1970 began in `zone`.
///
/// Counted in integers: `fromtimestamp` rounds through a float, and shifts a
/// value without a zone to the host's.
fn after_epoch<'py>(
    py: Python<'py>,
    micros: i64,
    zone: Option<Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let epoch = py
        .import("datetime")?
        .getattr("datetime")?
        .call1((1970, 1, 1, 0, 0, 0, 0, zone))?;
    epoch.call_method1("__add__", (timedelta(py, 0, micros)?,))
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
    let utc = py.import("datetime")?.getattr("timezone")?.getattr("utc")?;
    after_epoch(py, at.timestamp_micros(), Some(utc))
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

/// The temporal value a Python object is, or `None` for any other object.
///
/// # Errors
///
/// An `OverflowError` for a datetime out of range, and a `ValueError` for a
/// zone the value would lose.
pub(crate) fn temporal_from_py(object: &Bound<'_, PyAny>) -> PyResult<Option<TemporalValue>> {
    let py = object.py();
    if let Ok(own) = object.cast::<PyTemporal>() {
        return Ok(Some(own.get().inner.clone()));
    }
    if let Ok(own) = object.cast::<PyDuration>() {
        return Ok(Some(own.get().inner.clone()));
    }
    let module = py.import("datetime")?;
    let is = |class: &str| object.is_instance(&module.getattr(class)?);

    // A `datetime` is a `date` too, so it is asked for first.
    if is("datetime")? {
        return datetime_from_py(object).map(Some);
    }
    if is("date")? {
        let ordinal: i64 = object.call_method0("toordinal")?.extract()?;
        // At most `date.max`, three million days on.
        return Ok(Some(TemporalValue::Date {
            days_since_epoch: i32::try_from(ordinal - EPOCH_ORDINAL)?,
        }));
    }
    if is("time")? {
        let nanos_since_midnight = clock_nanos(object)?;
        return Ok(Some(if object.getattr("tzinfo")?.is_none() {
            TemporalValue::LocalTime {
                nanos_since_midnight,
            }
        } else {
            TemporalValue::Time {
                nanos_since_midnight,
                offset_seconds: utc_offset_seconds(object)?,
            }
        }));
    }
    if is("timedelta")? {
        return duration_from_py(object).map(Some);
    }
    Ok(None)
}

/// A `datetime.timedelta` as days and nanoseconds of one sign.
///
/// Python gives every length a remainder forward from its days: minus an hour
/// is there a day back and 23 hours on. It is taken as the hour it is.
fn duration_from_py(delta: &Bound<'_, PyAny>) -> PyResult<TemporalValue> {
    let part = |name: &str| delta.getattr(name)?.extract::<i64>().map(i128::from);
    let day = i128::from(NANOS_PER_DAY);
    let total = part("days")? * day
        + part("seconds")? * i128::from(NANOS_PER_SECOND)
        + part("microseconds")? * i128::from(NANOS_PER_MICRO)
        + i128::from(finer_nanos(delta, "nanoseconds")?);
    Ok(TemporalValue::Duration {
        months: 0,
        days: i64::try_from(total / day)?,
        nanos: i64::try_from(total % day)?,
    })
}

/// The nanoseconds a subclass counts past the microseconds; 0 without any.
///
/// The timestamps of data frame libraries are subclasses of Python's own.
fn finer_nanos(object: &Bound<'_, PyAny>, attribute: &str) -> PyResult<i64> {
    object
        .getattr_opt(attribute)?
        .map_or(Ok(0), |nanos| nanos.extract())
}

/// The nanoseconds since midnight on the clock of a `time` or a `datetime`.
fn clock_nanos(object: &Bound<'_, PyAny>) -> PyResult<i64> {
    let part = |name: &str| object.getattr(name)?.extract::<i64>();
    let seconds = part("hour")? * 3_600 + part("minute")? * 60 + part("second")?;
    Ok(seconds * NANOS_PER_SECOND
        + part("microsecond")? * NANOS_PER_MICRO
        + finer_nanos(object, "nanosecond")?)
}

/// A `datetime.datetime`, local without a zone and at an instant with one.
///
/// From the parts of its calendar and clock, in integers: `timestamp()` shifts
/// a value without a zone by the host's offset, and rounds through a float.
fn datetime_from_py(datetime: &Bound<'_, PyAny>) -> PyResult<TemporalValue> {
    let ordinal: i64 = datetime.call_method0("toordinal")?.extract()?;
    // Wider than the result: at the lower bound the day begins out of range,
    // and an instant can be in range whose wall clock is not.
    let wall = i128::from(ordinal - EPOCH_ORDINAL) * i128::from(NANOS_PER_DAY)
        + i128::from(clock_nanos(datetime)?);
    let count = |nanos: i128| i64::try_from(nanos).map_err(|_| out_of_range(datetime));

    let tzinfo = datetime.getattr("tzinfo")?;
    if tzinfo.is_none() {
        return Ok(TemporalValue::LocalDateTime {
            nanos_since_epoch: count(wall)?,
        });
    }
    let offset_seconds = utc_offset_seconds(datetime)?;
    let instant = wall - i128::from(offset_seconds) * i128::from(NANOS_PER_SECOND);
    Ok(TemporalValue::DateTime {
        nanos_since_epoch: count(instant)?,
        offset_seconds,
        timezone_name: zone_name(&tzinfo)?,
    })
}

/// The name of the zone a `tzinfo` stands for; `None` for a fixed offset.
///
/// The label a fixed offset may carry is no zone, and Python leaves it out
/// when it compares two.
///
/// # Errors
///
/// A `ValueError` for a zone that has rules but no name to know it by, or a
/// name the engine does not know: stored as its offset it would be another.
fn zone_name(tzinfo: &Bound<'_, PyAny>) -> PyResult<Option<String>> {
    // `zoneinfo` calls it `key`, the older libraries `zone`.
    for attribute in ["key", "zone"] {
        let Some(name) = tzinfo.getattr_opt(attribute)? else {
            continue;
        };
        if let Ok(name) = name.extract::<String>() {
            return match parse_timezone(&name) {
                Ok(_) => Ok(Some(name)),
                Err(e) => Err(PyValueError::new_err(format!(
                    "the time zone {name:?} is unknown to the database ({e}); convert the \
                     datetime to a fixed offset with astimezone()"
                ))),
            };
        }
    }
    // A fixed offset is the same with no datetime to go by.
    if !tzinfo
        .call_method1("utcoffset", (tzinfo.py().None(),))?
        .is_none()
    {
        return Ok(None);
    }
    Err(PyValueError::new_err(format!(
        "the time zone {tzinfo} has no name to store; use zoneinfo.ZoneInfo(name), or \
         convert the datetime to a fixed offset with astimezone()"
    )))
}

/// The UTC offset of an aware `datetime` or `time`, in whole seconds.
///
/// # Errors
///
/// A `ValueError` for an offset with a fraction of a second, which the engine
/// cannot hold; truncating it moved the instant.
fn utc_offset_seconds(value: &Bound<'_, PyAny>) -> PyResult<i32> {
    // `datetime.time.utcoffset()` takes no arguments, unlike `tzinfo`'s.
    let offset = value.call_method0("utcoffset")?;
    if offset.is_none() {
        return Err(PyValueError::new_err(format!(
            "the time zone of {value} has no fixed UTC offset; give a datetime, \
             or a time with a fixed-offset zone"
        )));
    }
    let part = |name: &str| offset.getattr(name)?.extract::<i64>();
    if part("microseconds")? != 0 {
        return Err(PyValueError::new_err(format!(
            "the UTC offset of {value} is not a whole number of seconds"
        )));
    }
    // An offset is strictly between -24 h and 24 h.
    Ok(i32::try_from(part("days")? * 86_400 + part("seconds")?)?)
}
