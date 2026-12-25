// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Dates, times and durations: one reader, one renderer, one arithmetic.
//!
//! This lives in `uni-common` because the storage layer, the query functions
//! and the Python bindings all need it, and each had its own.
//!
//! - **Reading** is [`TemporalParts::parse`], [`parse_datetime_utc`] and
//!   [`parse_duration`]. Nothing else hands text to `chrono`.
//! - **Rendering** is the `Display` of [`TemporalValue`]; [`datetime_value`]
//!   and [`local_datetime_value`] render the same way what a value cannot hold.
//! - **Arithmetic** is checked: [`add_days`], [`add_months`], [`add_seconds`],
//!   [`nanos_from_civil`], [`CypherDuration`], [`plus_duration`]. A result past
//!   its type is a [`TemporalRangeError`].

// Rust guideline compliant

mod arith;
mod decimal;
mod parse;
mod wide;
mod zone;

use anyhow::{Result, anyhow};
use chrono::{DateTime, NaiveDateTime, Utc};

pub use arith::{
    CypherDuration, DurationParts, DurationUnit, TemporalRangeError, add_days, add_months,
    add_seconds, date_of_epoch_days, epoch_days, months_between, nanos_between, nanos_from_civil,
    nanos_of_day, reoffset_time, subsecond_nanos, time_of_day,
};
pub use decimal::Decimal;
pub use parse::{
    CarriedInstant, TemporalParts, carried_instant, classify_temporal, is_out_of_range,
    parse_datetime_utc, parse_duration,
};
pub use wide::{WideDate, WideDateTime, render_wide_nanos};
pub use zone::{TimezoneInfo, parse_offset, parse_timezone};

use crate::value::{TemporalValue, Value, format_naive_time, format_offset};

/// The earliest instant a `DATETIME` or `TIMESTAMP` property holds: 64-bit
/// nanoseconds since 1970.
pub const MIN_DATETIME: &str = "1677-09-21T00:12:43.145224192Z";

/// The latest instant a `DATETIME` or `TIMESTAMP` property holds.
pub const MAX_DATETIME: &str = "2262-04-11T23:47:16.854775807Z";

/// A date and time as a value in range renders.
fn render_local(at: NaiveDateTime) -> String {
    format!(
        "{}T{}",
        at.date().format("%Y-%m-%d"),
        format_naive_time(&at.time())
    )
}

/// An offset from UTC as values render it: `Z`, `-00:30`, `+02:05:59`.
///
/// # Examples
///
/// ```
/// assert_eq!(uni_common::datetime::render_offset(-1_800), "-00:30");
/// ```
#[must_use]
pub fn render_offset(offset_seconds: i32) -> String {
    format_offset(offset_seconds)
}

/// The `LOCAL DATETIME` showing `at`.
///
/// Outside [`MIN_DATETIME`] to [`MAX_DATETIME`] it is the text of one, which
/// [`carried_instant`] reads back: a value counts nanoseconds in 64 bits.
///
/// # Examples
///
/// ```
/// use uni_common::Value;
/// use uni_common::datetime::{TemporalParts, local_datetime_value};
///
/// let at = |text| TemporalParts::parse(text).unwrap().local().unwrap();
/// assert!(matches!(local_datetime_value(at("2020-01-01")), Value::Temporal(_)));
/// assert_eq!(
///     local_datetime_value(at("1600-01-01")),
///     Value::String("1600-01-01T00:00".into())
/// );
/// ```
#[must_use]
pub fn local_datetime_value(at: NaiveDateTime) -> Value {
    nanos_from_civil(at).map_or_else(
        |_| Value::String(render_local(at)),
        |nanos_since_epoch| Value::Temporal(TemporalValue::LocalDateTime { nanos_since_epoch }),
    )
}

/// The `DATETIME` whose wall clock in `zone` shows `local`; UTC without one.
///
/// Out of range it is the text of one, as for [`local_datetime_value`].
///
/// # Errors
///
/// Fails where the zone skips `local`, and past the last date there is.
pub fn datetime_value(local: NaiveDateTime, zone: Option<&TimezoneInfo>) -> Result<Value> {
    let (offset_seconds, timezone_name) = match zone {
        None => (0, None),
        Some(zone) => (
            zone.offset_for_local(&local)?.local_minus_utc(),
            zone.name().map(str::to_owned),
        ),
    };
    let utc = add_seconds(local, -i64::from(offset_seconds))?;
    Ok(match nanos_from_civil(utc) {
        Ok(nanos_since_epoch) => Value::Temporal(TemporalValue::DateTime {
            nanos_since_epoch,
            offset_seconds,
            timezone_name,
        }),
        Err(_) => {
            let name = timezone_name.map_or_else(String::new, |name| format!("[{name}]"));
            Value::String(format!(
                "{}{}{name}",
                render_local(local),
                format_offset(offset_seconds)
            ))
        }
    })
}

/// The `DATETIME` in `zone` at the instant that is `utc` in UTC.
///
/// # Errors
///
/// Fails past the last date there is.
pub fn datetime_value_at(utc: NaiveDateTime, zone: &TimezoneInfo) -> Result<Value> {
    let offset = zone.offset_for_utc(&utc);
    let local = add_seconds(utc, i64::from(offset.local_minus_utc()))?;
    let zone = match zone {
        // Of the two hours one wall clock shows, the one meant.
        TimezoneInfo::Named { zone, .. } => TimezoneInfo::Named {
            zone: *zone,
            offset: Some(offset),
        },
        fixed => *fixed,
    };
    datetime_value(local, Some(&zone))
}

/// The instant of a date, a datetime, or text that spells one, in UTC.
///
/// Without a zone it is taken as UTC, and a date as its midnight.
///
/// # Errors
///
/// Fails for a value of any other type, a time included: it has no date.
///
/// # Examples
///
/// ```
/// use uni_common::datetime::instant_of;
/// use uni_common::{TemporalValue, Value};
///
/// let day = Value::Temporal(TemporalValue::Date { days_since_epoch: 1 });
/// assert_eq!(instant_of(&day)?.timestamp(), 86_400);
/// assert!(instant_of(&Value::Int(1)).is_err());
/// # Ok::<(), anyhow::Error>(())
/// ```
pub fn instant_of(value: &Value) -> Result<DateTime<Utc>> {
    let not_one = || anyhow!("Expected a datetime or the text of one, got {value}");
    match value {
        // At the offset it has, whatever its zone's is by now.
        Value::Temporal(
            TemporalValue::DateTime {
                nanos_since_epoch, ..
            }
            | TemporalValue::LocalDateTime { nanos_since_epoch },
        ) => Ok(DateTime::from_timestamp_nanos(*nanos_since_epoch)),
        Value::Temporal(temporal) => TemporalParts::of(temporal)?
            .ok_or_else(not_one)?
            .utc()
            .map(|utc| utc.and_utc()),
        Value::String(text) => parse_datetime_utc(text),
        _ => Err(not_one()),
    }
}

/// `start` moved by a duration: `start + by`.
///
/// Months move first, to the last day of a month that is too short, then days,
/// then the time. A date takes the whole days of the time; a time goes around
/// the clock and takes nothing else. `None` if `start` is no date or time.
/// A datetime out of range, which is carried as text, moves like any other.
///
/// # Errors
///
/// Fails if the result is no date, or a time its zone skips.
///
/// # Examples
///
/// ```
/// use uni_common::datetime::{CypherDuration, TemporalParts, local_datetime_value, plus_duration};
///
/// let start = TemporalParts::parse("2020-01-31T12:00")?.local().unwrap();
/// let moved = plus_duration(
///     &local_datetime_value(start),
///     &CypherDuration::new(1, 0, 43_200_000_000_000),
/// )?;
/// assert_eq!(moved.unwrap().to_string(), "2020-03-01T00:00");
/// # Ok::<(), anyhow::Error>(())
/// ```
pub fn plus_duration(start: &Value, by: &CypherDuration) -> Result<Option<Value>> {
    let start = match start {
        Value::Temporal(start) => start,
        Value::String(text) if carried_instant(text).is_some() => {
            let read = TemporalParts::parse(text)?;
            let Some(local) = read.local() else {
                return Ok(None);
            };
            let local = arith::shift(local, by)?;
            return Ok(Some(match &read.zone {
                Some(zone) => datetime_value(local, Some(zone))?,
                None => local_datetime_value(local),
            }));
        }
        _ => return Ok(None),
    };
    Ok(Some(match start {
        TemporalValue::Date { days_since_epoch } => {
            let date = date_of_epoch_days((*days_since_epoch).into())?;
            Value::Temporal(TemporalValue::Date {
                days_since_epoch: epoch_days(arith::shift_date(date, by)?),
            })
        }
        TemporalValue::LocalTime {
            nanos_since_midnight,
        } => Value::Temporal(TemporalValue::LocalTime {
            nanos_since_midnight: arith::shift_time(*nanos_since_midnight, by.nanos),
        }),
        TemporalValue::Time {
            nanos_since_midnight,
            offset_seconds,
        } => Value::Temporal(TemporalValue::Time {
            nanos_since_midnight: arith::shift_time(*nanos_since_midnight, by.nanos),
            offset_seconds: *offset_seconds,
        }),
        TemporalValue::LocalDateTime { nanos_since_epoch } => {
            let local = DateTime::from_timestamp_nanos(*nanos_since_epoch).naive_utc();
            local_datetime_value(arith::shift(local, by)?)
        }
        TemporalValue::DateTime {
            nanos_since_epoch,
            offset_seconds,
            ..
        } => {
            let local = crate::value::local_datetime(*nanos_since_epoch, *offset_seconds);
            let zone = TimezoneInfo::of(start)?;
            datetime_value(arith::shift(local, by)?, zone.as_ref())?
        }
        TemporalValue::Duration { .. } | TemporalValue::Btic { .. } => return Ok(None),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(text: &str) -> Value {
        let read = TemporalParts::parse(text).unwrap_or_else(|e| panic!("{text}: {e}"));
        match (read.local(), &read.zone) {
            (Some(local), None) => local_datetime_value(local),
            (Some(local), zone) => datetime_value(local, zone.as_ref()).unwrap(),
            (None, _) => panic!("{text} has no date"),
        }
    }

    fn moved(text: &str, by: &str) -> Result<String> {
        let by = parse_duration(by)?;
        Ok(plus_duration(&value(text), &by)?.unwrap().to_string())
    }

    #[test]
    fn a_datetime_moves_by_months_then_days_then_time() {
        for (start, by, want) in [
            ("2020-01-31T12:00", "P1M", "2020-02-29T12:00"),
            ("2020-01-31T12:00", "P1M1DT12H", "2020-03-02T00:00"),
            (
                "2020-01-01T00:00Z",
                "PT-0.000000001S",
                "2019-12-31T23:59:59.999999999Z",
            ),
            (
                "2020-07-01T12:00+02:00[Europe/Berlin]",
                "P6M",
                "2021-01-01T12:00+01:00[Europe/Berlin]",
            ),
            // Out of range and back in, and the other way.
            ("1600-01-01T00:00Z", "P400Y", "2000-01-01T00:00Z"),
            ("2000-01-01T00:00", "P-400Y", "1600-01-01T00:00"),
            (
                "1600-01-01T00:00:00.500+01:00",
                "P1D",
                "1600-01-02T00:00:00.5+01:00",
            ),
        ] {
            assert_eq!(moved(start, by).unwrap(), want, "{start} + {by}");
        }
        for by in ["P300000Y", "P-300000Y", "P2147483647D"] {
            assert!(moved("2020-01-01T00:00Z", by).is_err(), "{by}");
        }
        // The clocks go from two to three.
        assert!(moved("2015-03-28T02:30[Europe/Berlin]", "P1D").is_err());
    }

    #[test]
    fn only_a_date_or_a_time_moves() {
        let by = CypherDuration::new(1, 1, 90_000_000_000_000);
        for other in [
            Value::Null,
            Value::Int(1),
            Value::String("2020-01-01".into()),
            Value::String("2020-01-01T00:00Z".into()),
            by.to_temporal_value(),
        ] {
            assert_eq!(plus_duration(&other, &by).unwrap(), None, "{other:?}");
        }
        // 25 hours: a day for a date, an hour for a time.
        let date = Value::Temporal(TemporalValue::Date {
            days_since_epoch: 0,
        });
        let time = Value::Temporal(TemporalValue::Time {
            nanos_since_midnight: 0,
            offset_seconds: 3_600,
        });
        let text = |v: &Value| plus_duration(v, &by).unwrap().unwrap().to_string();
        assert_eq!(text(&date), "1970-02-03");
        assert_eq!(text(&time), "01:00+01:00");
        let last = Value::Temporal(TemporalValue::Date {
            days_since_epoch: i32::MAX,
        });
        assert!(plus_duration(&last, &by).is_err());
    }

    #[test]
    fn an_instant_keeps_its_hour_in_a_zone() {
        let zone = parse_timezone("Europe/Berlin").unwrap();
        for (utc, want) in [
            ("2015-10-25T00:30", "2015-10-25T02:30+02:00[Europe/Berlin]"),
            ("2015-10-25T01:30", "2015-10-25T02:30+01:00[Europe/Berlin]"),
        ] {
            let utc = TemporalParts::parse(utc).unwrap().local().unwrap();
            let there = datetime_value_at(utc, &zone).unwrap();
            assert_eq!(there.to_string(), want);
            // And moving by nothing leaves it there.
            let still = plus_duration(&there, &CypherDuration::default()).unwrap();
            assert_eq!(still, Some(there));
        }
    }
}
