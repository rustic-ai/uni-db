// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Dates, times and durations between Python and the engine.
//!
//! Python counts microseconds, starts its years at 1 and has no duration with
//! months. A value that one of Python's own types holds exactly becomes that
//! type. One that needs more becomes a subclass of it from the `uni_db`
//! package (`Duration`, `Time`, `DateTime`), and only what none can stand for
//! a class of its own (`CalendarDuration`, `WideDate`). Nothing is rounded.
//!
//! The bindings and the plugin adapters both convert here, so a value is the
//! same object to a caller and to a plugin.

#![cfg(feature = "pyo3")]

use pyo3::exceptions::{PyImportError, PyOverflowError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString};
use uni_common::datetime::{MAX_DATETIME, MIN_DATETIME, parse_timezone};
use uni_common::value::TemporalValue;

// Rust guideline compliant

const NANOS_PER_MICRO: i64 = 1_000;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
const NANOS_PER_DAY: i64 = 86_400 * NANOS_PER_SECOND;

/// `datetime.date(1970, 1, 1).toordinal()`.
const EPOCH_ORDINAL: i64 = 719_163;

/// `datetime.date.max.toordinal()`, of the last day of the year 9999.
const MAX_ORDINAL: i64 = 3_652_059;

/// The Python module of the types for what Python's own cannot hold.
const TYPES_MODULE: &str = "uni_db._temporal";

/// The refusal of a datetime no nanosecond count can hold.
fn out_of_range(datetime: impl std::fmt::Display) -> PyErr {
    PyOverflowError::new_err(format!(
        "datetime {datetime} is outside the supported range ({MIN_DATETIME} to {MAX_DATETIME})"
    ))
}

/// Converts a temporal value to the Python object that holds it exactly.
///
/// # Errors
///
/// An `ImportError` for a value that needs a type of the `uni_db` package in
/// an interpreter without it, and a `TypeError` for an interval, which is no
/// date, time or duration.
pub fn temporal_to_py<'py>(py: Python<'py>, value: &TemporalValue) -> PyResult<Bound<'py, PyAny>> {
    let module = py.import("datetime")?;
    match value {
        TemporalValue::Date { days_since_epoch } => {
            let ordinal = EPOCH_ORDINAL + i64::from(*days_since_epoch);
            let class = if (1..=MAX_ORDINAL).contains(&ordinal) {
                module.getattr("date")?
            } else {
                types(py)?.getattr("WideDate")?
            };
            class.call_method1("fromordinal", (ordinal,))
        }
        TemporalValue::LocalTime {
            nanos_since_midnight,
        } => time(&module, *nanos_since_midnight, None),
        TemporalValue::Time {
            nanos_since_midnight,
            offset_seconds,
        } => time(
            &module,
            *nanos_since_midnight,
            Some(fixed_zone(py, *offset_seconds, None)?),
        ),
        TemporalValue::LocalDateTime { nanos_since_epoch } => {
            let (micros, finer) = split_micros(*nanos_since_epoch);
            with_nanos(after_epoch(py, micros, None)?, "DateTime", finer)
        }
        TemporalValue::DateTime {
            nanos_since_epoch,
            offset_seconds,
            timezone_name,
        } => {
            let (micros, finer) = split_micros(*nanos_since_epoch);
            let utc = utc_from_micros(py, micros)?;
            let at = zoned(&utc, *offset_seconds, timezone_name.as_deref())?;
            with_nanos(at, "DateTime", finer)
        }
        TemporalValue::Duration {
            months,
            days,
            nanos,
        } => duration(py, *months, *days, *nanos),
        TemporalValue::Btic { .. } => Err(PyTypeError::new_err(format!(
            "{value} is an interval, not a date, time or duration"
        ))),
    }
}

/// The module of the types for what Python's own cannot hold.
fn types(py: Python<'_>) -> PyResult<Bound<'_, PyModule>> {
    py.import(TYPES_MODULE).map_err(|cause| {
        let refused = PyImportError::new_err(
            "the value is finer or wider than Python's own type; the type that holds it is in \
             the `uni_db` package, which this interpreter cannot import",
        );
        refused.set_cause(py, Some(cause));
        refused
    })
}

/// [`types`] if it has been imported: without it, no object is of them.
fn loaded_types(py: Python<'_>) -> PyResult<Option<Bound<'_, PyAny>>> {
    let modules = py.import("sys")?.getattr("modules")?;
    // `None` there marks a module as one that cannot be imported.
    let module = modules.cast::<PyDict>()?.get_item(TYPES_MODULE)?;
    Ok(module.filter(|module| !module.is_none()))
}

/// Whole microseconds, rounded down, and the nanoseconds left.
///
/// Rounded down, so that a time stays inside its day and the rest is 0 to 999.
fn split_micros(nanos: i64) -> (i64, i64) {
    (
        nanos.div_euclid(NANOS_PER_MICRO),
        nanos.rem_euclid(NANOS_PER_MICRO),
    )
}

/// `plain`, or the `class` that adds `nanos` to it if there are any.
fn with_nanos<'py>(
    plain: Bound<'py, PyAny>,
    class: &str,
    nanos: i64,
) -> PyResult<Bound<'py, PyAny>> {
    if nanos == 0 {
        return Ok(plain);
    }
    types(plain.py())?
        .getattr(class)?
        .call_method1("_with", (plain, nanos))
}

/// The instant `utc` on the clock of the zone it was stored with.
fn zoned<'py>(
    utc: &Bound<'py, PyAny>,
    offset_seconds: i32,
    name: Option<&str>,
) -> PyResult<Bound<'py, PyAny>> {
    let py = utc.py();
    let at = |zone: Bound<'py, PyAny>| utc.call_method1("astimezone", (zone,));
    let Some(name) = name else {
        return at(fixed_zone(py, offset_seconds, None)?);
    };
    // A name that is no zone's is a label, as Python's own offsets have:
    // earlier versions stored `tzname()`.
    if parse_timezone(name).is_err() {
        return at(fixed_zone(py, offset_seconds, Some(name))?);
    }
    let by_rules = py
        .import("zoneinfo")
        .and_then(|zones| zones.getattr("ZoneInfo")?.call1((name,)))
        .and_then(at);
    match by_rules {
        // The rules this Python has may give the zone another offset.
        Ok(at) if utc_offset_seconds(&at)? == offset_seconds => Ok(at),
        _ => {
            let offset = timedelta(py, 0, i64::from(offset_seconds) * 1_000_000)?;
            at(types(py)?.getattr("ZoneOffset")?.call1((name, offset))?)
        }
    }
}

/// The duration of these counts, each kept as it is.
fn duration(py: Python<'_>, months: i64, days: i64, nanos: i64) -> PyResult<Bound<'_, PyAny>> {
    if months == 0 {
        // A `timedelta` turns 24 hours into a day and gives every part the
        // sign of its days: only one it leaves alone reads back the same.
        let plain = nanos % NANOS_PER_MICRO == 0
            && (-NANOS_PER_DAY < nanos && nanos < NANOS_PER_DAY)
            && days.signum() * nanos.signum() >= 0;
        let made = if plain {
            timedelta(py, days, nanos / NANOS_PER_MICRO)
        } else {
            types(py)?
                .getattr("Duration")?
                .call_method1("_of_counts", (days, nanos))
        };
        match made {
            // Longer than any `timedelta`.
            Err(e) if e.is_instance_of::<PyOverflowError>(py) => {}
            made => return made,
        }
    }
    types(py)?
        .getattr("CalendarDuration")?
        .call_method1("_of_counts", (months, days, nanos))
}

/// A `datetime.time` or `uni_db.Time`, `nanos` after midnight.
fn time<'py>(
    module: &Bound<'py, PyModule>,
    nanos: i64,
    zone: Option<Bound<'py, PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let (micros, finer) = split_micros(nanos);
    let seconds = micros / 1_000_000;
    let plain = module.getattr("time")?.call1((
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60,
        micros % 1_000_000,
        zone,
    ))?;
    with_nanos(plain, "Time", finer)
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

/// The `datetime.datetime` in UTC that many microseconds after 1970 began.
///
/// # Errors
///
/// An `OverflowError` for a year past 9999.
pub fn utc_from_micros(py: Python<'_>, micros: i64) -> PyResult<Bound<'_, PyAny>> {
    let utc = py.import("datetime")?.getattr("timezone")?.getattr("utc")?;
    after_epoch(py, micros, Some(utc))
}

/// The temporal value a Python object is, or `None` for any other object.
///
/// # Errors
///
/// An `OverflowError` for a datetime out of range, and a `ValueError` for a
/// zone the value would lose.
pub fn temporal_from_py(object: &Bound<'_, PyAny>) -> PyResult<Option<TemporalValue>> {
    // Most objects are of one of these, and none is a date.
    if object.is_exact_instance_of::<PyString>()
        || object.is_exact_instance_of::<PyInt>()
        || object.is_exact_instance_of::<PyFloat>()
        || object.is_exact_instance_of::<PyBool>()
        || object.is_exact_instance_of::<PyList>()
        || object.is_exact_instance_of::<PyDict>()
    {
        return Ok(None);
    }
    let py = object.py();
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
    let ours = loaded_types(py)?;
    let is_ours = |class: &str| match &ours {
        Some(types) => object.is_instance(&types.getattr(class)?),
        None => Ok(false),
    };
    // Ahead of `timedelta`, which a `Duration` is too.
    if is_ours("Duration")? || is_ours("CalendarDuration")? {
        let (months, days, nanos): (i64, i64, i64) = object.call_method0("_counts")?.extract()?;
        return Ok(Some(TemporalValue::Duration {
            months,
            days,
            nanos,
        }));
    }
    if is("timedelta")? {
        return duration_from_py(object).map(Some);
    }
    if is_ours("WideDate")? {
        let ordinal: i64 = object.call_method0("toordinal")?.extract()?;
        // The type refuses a day out of this range.
        return Ok(Some(TemporalValue::Date {
            days_since_epoch: i32::try_from(ordinal - EPOCH_ORDINAL)?,
        }));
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_types;
    use std::ffi::CString;

    const HOUR: i64 = 3_600 * NANOS_PER_SECOND;

    fn duration_of(months: i64, days: i64, nanos: i64) -> TemporalValue {
        TemporalValue::Duration {
            months,
            days,
            nanos,
        }
    }

    fn paris(nanos_since_epoch: i64, offset_seconds: i32, name: &str) -> TemporalValue {
        TemporalValue::DateTime {
            nanos_since_epoch,
            offset_seconds,
            timezone_name: Some(name.to_owned()),
        }
    }

    /// Every value comes back as it was, and is of the type beside it, or of a
    /// subclass of that.
    #[test]
    fn every_value_is_kept_and_has_the_type_of_its_kind() {
        let _types = test_types::installed();
        let cases = [
            (duration_of(0, 0, 23 * HOUR), "timedelta", "timedelta"),
            (duration_of(0, 0, 24 * HOUR), "timedelta", "Duration"),
            (duration_of(0, 1, -HOUR), "timedelta", "Duration"),
            (duration_of(0, -1, -HOUR), "timedelta", "timedelta"),
            (duration_of(0, 0, -1), "timedelta", "Duration"),
            (duration_of(0, 999_999_999, 0), "timedelta", "timedelta"),
            (duration_of(1, 0, 0), "", "CalendarDuration"),
            (duration_of(0, 1_000_000_000, 0), "", "CalendarDuration"),
            (
                duration_of(0, 999_999_999, 24 * HOUR),
                "",
                "CalendarDuration",
            ),
            (duration_of(0, i64::MIN, i64::MAX), "", "CalendarDuration"),
            (
                TemporalValue::Date {
                    days_since_epoch: 2_932_896,
                },
                "date",
                "date",
            ),
            (
                TemporalValue::Date {
                    days_since_epoch: 2_932_897,
                },
                "",
                "WideDate",
            ),
            (
                TemporalValue::Date {
                    days_since_epoch: i32::MIN,
                },
                "",
                "WideDate",
            ),
            (
                TemporalValue::LocalTime {
                    nanos_since_midnight: 24 * HOUR - 1,
                },
                "time",
                "Time",
            ),
            (
                TemporalValue::Time {
                    nanos_since_midnight: HOUR,
                    offset_seconds: -5_400,
                },
                "time",
                "time",
            ),
            (
                TemporalValue::LocalDateTime {
                    nanos_since_epoch: -1,
                },
                "datetime",
                "DateTime",
            ),
            (
                TemporalValue::LocalDateTime {
                    nanos_since_epoch: i64::MIN,
                },
                "datetime",
                "DateTime",
            ),
            (
                TemporalValue::DateTime {
                    nanos_since_epoch: i64::MAX,
                    offset_seconds: 3_600,
                    timezone_name: None,
                },
                "datetime",
                "DateTime",
            ),
            // An offset these rules do not give the zone.
            (paris(0, 7_201, "Europe/Paris"), "datetime", "datetime"),
            (paris(1, 7_201, "Europe/Paris"), "datetime", "DateTime"),
        ];
        Python::attach(|py| {
            let datetime = py.import("datetime").unwrap();
            for (value, base, class) in cases {
                let object = temporal_to_py(py, &value).unwrap();
                assert_eq!(object.get_type().name().unwrap(), class, "{value}");
                if !base.is_empty() {
                    let base = datetime.getattr(base).unwrap();
                    assert!(object.is_instance(&base).unwrap(), "{value}");
                }
                assert_eq!(temporal_from_py(&object).unwrap(), Some(value));
            }
        });
    }

    #[test]
    fn an_unknown_zone_keeps_its_name_and_offset() {
        let _types = test_types::installed();
        let value = paris(0, 7_201, "Europe/Paris");
        Python::attach(|py| {
            let zone = temporal_to_py(py, &value)
                .unwrap()
                .getattr("tzinfo")
                .unwrap();
            assert_eq!(zone.get_type().name().unwrap(), "ZoneOffset");
            let key: String = zone.getattr("key").unwrap().extract().unwrap();
            assert_eq!(key, "Europe/Paris");
        });
    }

    /// In a host without the package, a value Python holds still converts, and
    /// one it does not is refused, never rounded.
    #[test]
    fn without_the_package_a_finer_value_is_refused() {
        let _types = test_types::without();
        Python::attach(|py| {
            let hour = duration_of(0, 0, HOUR);
            let object = temporal_to_py(py, &hour).unwrap();
            assert_eq!(temporal_from_py(&object).unwrap(), Some(hour));
            for value in [duration_of(1, 0, 0), duration_of(0, 0, 1)] {
                let error = temporal_to_py(py, &value).unwrap_err();
                assert!(error.is_instance_of::<PyImportError>(py), "{error}");
            }
        });
    }

    #[test]
    fn an_object_of_another_kind_is_none() {
        Python::initialize();
        Python::attach(|py| {
            for source in ["1", "'2024-01-01'", "None", "[1]", "{'days': 1}"] {
                let code = CString::new(source).unwrap();
                let object = py.eval(&code, None, None).unwrap();
                assert_eq!(temporal_from_py(&object).unwrap(), None, "{source}");
            }
        });
    }
}
