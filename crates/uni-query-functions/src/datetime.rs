// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Temporal functions for Cypher query evaluation.
//!
//! The constructors `date`, `time`, `localtime`, `datetime`, `localdatetime`
//! and `duration`, their `truncate`, epoch and `duration.between` relatives,
//! and the components of a value (`d.year`). Text is read, and dates and times
//! are computed with, by `uni_common::datetime` alone.

use anyhow::{Result, anyhow};
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike, Utc};
use std::borrow::Cow;
use std::collections::HashMap;
// Re-exported for the modules that name them `crate::datetime::..`.
pub use uni_common::TemporalType;
pub use uni_common::datetime::{
    CypherDuration, TimezoneInfo, classify_temporal, parse_datetime_utc, parse_duration,
    parse_timezone,
};
use uni_common::datetime::{
    Decimal, DurationParts, DurationUnit, TemporalParts, TemporalRangeError, WideDate,
    WideDateTime, add_days, add_months, add_seconds, datetime_value, datetime_value_at, epoch_days,
    local_datetime_value, months_between, nanos_between, nanos_of_day, render_offset,
    render_wide_nanos, reoffset_time, subsecond_nanos,
};
use uni_common::options::{OptionError, OptionErrorKind};
use uni_common::{TemporalValue, Value};

const NANOS_PER_SECOND: i64 = 1_000_000_000;
const NANOS_PER_DAY: i64 = 86_400 * NANOS_PER_SECOND;

// ============================================================================
// Values and their parts
// ============================================================================

fn date_value(date: NaiveDate) -> Value {
    Value::Temporal(TemporalValue::Date {
        days_since_epoch: epoch_days(date),
    })
}

fn local_time_value(time: NaiveTime) -> Value {
    Value::Temporal(TemporalValue::LocalTime {
        nanos_since_midnight: nanos_of_day(time),
    })
}

fn time_value(time: NaiveTime, offset_seconds: i32) -> Value {
    Value::Temporal(TemporalValue::Time {
        nanos_since_midnight: nanos_of_day(time),
        offset_seconds,
    })
}

/// The date, time and zone of a temporal value or of text that spells one.
fn parts_of(value: &Value) -> Result<TemporalParts> {
    match value {
        Value::Temporal(temporal) => TemporalParts::of(temporal)?.ok_or_else(|| {
            anyhow!(
                "Expected a date or a time, got a {:?}",
                temporal.temporal_type()
            )
        }),
        Value::String(text) => TemporalParts::parse(text),
        other => Err(anyhow!(
            "Expected a date or a time, or the text of one, got a {}",
            other.type_name()
        )),
    }
}

/// [`parts_of`] where a time is asked for: `2140` is 21:40, not a year.
fn time_parts_of(value: &Value) -> Result<TemporalParts> {
    match value {
        Value::String(text) => TemporalParts::parse_time(text),
        other => parts_of(other),
    }
}

/// The date of `parts`, which nothing stands in for.
fn date_of(parts: &TemporalParts) -> Result<NaiveDate> {
    // Today's date in its place made one query answer differently tomorrow.
    parts
        .date
        .ok_or_else(|| anyhow!("the value has no date component"))
}

/// The time of `parts`; a date begins at midnight.
fn time_of(parts: &TemporalParts) -> NaiveTime {
    parts.time.unwrap_or(NaiveTime::MIN)
}

/// The seconds east of UTC of `parts`, if they have a zone.
///
/// A named zone beside a time without a date is taken as of today.
fn offset_of(parts: &TemporalParts) -> Result<Option<i32>> {
    let Some(zone) = &parts.zone else {
        return Ok(None);
    };
    match parts.local() {
        Some(local) => zone.offset_for_local(&local).map(|o| o.local_minus_utc()),
        None => zone.offset_seconds_on(now().date_naive()),
    }
    .map(Some)
}

// ============================================================================
// Public API
// ============================================================================

/// Evaluate a temporal function using a frozen statement clock.
///
/// Routes to the appropriate handler based on function name. Supports:
/// - Basic constructors: DATE, TIME, DATETIME, LOCALDATETIME, LOCALTIME, DURATION
/// - Extraction: YEAR, MONTH, DAY, HOUR, MINUTE, SECOND
/// - Dotted namespace functions: DATETIME.FROMEPOCH, DATE.TRUNCATE, etc.
///
/// For zero-arg temporal constructors (e.g. `time()`, `datetime()`), uses the
/// provided `frozen_now` instead of the clock in scope.  This ensures that
/// all occurrences within the same statement return an identical value, as
/// required by the OpenCypher specification.
///
/// # Errors
///
/// As [`eval_datetime_function`].
pub fn eval_datetime_function_with_clock(
    name: &str,
    args: &[Value],
    frozen_now: DateTime<Utc>,
) -> Result<Value> {
    // Zero-arg temporal constructors use the frozen clock.
    if args.is_empty()
        && let Some((clock, "" | "STATEMENT" | "TRANSACTION")) = clock_of(name)
    {
        return now_value(clock, frozen_now);
    }
    // Fall through to the regular eval for non-clock functions or functions with args
    eval_datetime_function(name, args)
}

/// The constructor and the clock `name` names, as in `DATE.STATEMENT`.
fn clock_of(name: &str) -> Option<(&str, &str)> {
    let (function, clock) = name.split_once('.').unwrap_or((name, ""));
    let known = matches!(
        function,
        "DATE" | "TIME" | "LOCALTIME" | "DATETIME" | "LOCALDATETIME"
    ) && matches!(clock, "" | "STATEMENT" | "TRANSACTION" | "REALTIME");
    known.then_some((function, clock))
}

/// What constructor `function` answers without an argument at `now`.
fn now_value(function: &str, now: DateTime<Utc>) -> Result<Value> {
    let local = || now.with_timezone(&chrono::Local).naive_local();
    Ok(match function {
        "DATE" => date_value(now.date_naive()),
        "TIME" => time_value(now.time(), 0),
        "LOCALTIME" => local_time_value(local().time()),
        "DATETIME" => datetime_value(now.naive_utc(), None)?,
        "LOCALDATETIME" => local_datetime_value(local()),
        other => return Err(anyhow!("Unknown datetime function: {other}")),
    })
}

/// The clock a function reads: the statement's, for every function but
/// `realtime`.
fn now() -> DateTime<Utc> {
    uni_common::statement_limits::statement_time()
}

/// Evaluates a temporal function by its upper-case name.
///
/// Whatever needs the current time, from `datetime()` to the date a named time
/// zone's offset is read at, takes it from the clock of the running statement
/// ([`uni_common::statement_limits::statement_time`]). Only the `realtime`
/// functions read the wall clock.
///
/// # Errors
///
/// Fails for a name there is not, for arguments the function does not take,
/// for text it cannot read, and for a result out of range.
pub fn eval_datetime_function(name: &str, args: &[Value]) -> Result<Value> {
    if let Some((function, clock)) = clock_of(name) {
        return match (function, args) {
            (_, []) => {
                let now = if clock == "REALTIME" {
                    Utc::now()
                } else {
                    now()
                };
                now_value(function, now)
            }
            ("DATE", _) => eval_date(args),
            ("TIME", _) => eval_time(args),
            ("LOCALTIME", _) => eval_localtime(args),
            ("DATETIME", _) => eval_datetime(args),
            _ => eval_localdatetime(args),
        };
    }
    match name {
        "DURATION" => eval_duration(args),

        // Extraction functions
        "YEAR" | "MONTH" | "DAY" | "HOUR" | "MINUTE" | "SECOND" => eval_extract(args, name),

        // Epoch functions
        "DATETIME.FROMEPOCH" => eval_datetime_fromepoch(args),
        "DATETIME.FROMEPOCHMILLIS" => eval_datetime_fromepochmillis(args),

        // Truncate functions
        "DATE.TRUNCATE" => eval_truncate("date", args),
        "TIME.TRUNCATE" => eval_truncate("time", args),
        "DATETIME.TRUNCATE" => eval_truncate("datetime", args),
        "LOCALDATETIME.TRUNCATE" => eval_truncate("localdatetime", args),
        "LOCALTIME.TRUNCATE" => eval_truncate("localtime", args),

        // Duration between functions
        "DURATION.BETWEEN" => eval_duration_between(args),
        "DURATION.INMONTHS" => eval_duration_in_months(args),
        "DURATION.INDAYS" => eval_duration_in_days(args),
        "DURATION.INSECONDS" => eval_duration_in_seconds(args),

        // BTIC temporal interval constructor
        "BTIC" => eval_btic(args),

        _ => Err(anyhow!("Unknown datetime function: {}", name)),
    }
}

/// Construct a BTIC temporal interval from a string literal.
///
/// Accepts ISO 8601 inspired formats via `uni_btic::parse::parse_btic_literal`:
/// - `btic('1985')` → year interval
/// - `btic('1985-03/2024-06')` → range with solidus
/// - `btic('~1985')` → approximate certainty
/// - `btic('2020-03/')` → ongoing (unbounded hi)
/// - `btic('/')` → fully unbounded
fn eval_btic(args: &[Value]) -> Result<Value> {
    if args.is_empty() {
        return Err(anyhow!("btic() requires exactly 1 argument"));
    }
    if args.len() > 1 {
        return Err(anyhow!("btic() accepts 1 argument, got {}", args.len()));
    }
    match &args[0] {
        Value::Null => Ok(Value::Null),
        Value::String(s) => {
            let btic = uni_btic::parse::parse_btic_literal(s).map_err(|e| {
                anyhow!(
                    "TypeError: InvalidArgumentValue - btic() failed to parse '{}': {}",
                    s,
                    e
                )
            })?;
            Ok(Value::Temporal(uni_common::TemporalValue::Btic {
                lo: btic.lo(),
                hi: btic.hi(),
                meta: btic.meta(),
            }))
        }
        other => Err(anyhow!("btic() argument must be a string, got: {}", other)),
    }
}

// ============================================================================
// Temporal Component Accessors (for property access on temporals)
// ============================================================================

/// `YEAR(x)` and its relatives; `name` is the upper-case component.
fn eval_extract(args: &[Value], name: &str) -> Result<Value> {
    let [value] = args else {
        return Err(anyhow!("Extract function requires 1 argument"));
    };
    if value.is_null() {
        return Ok(Value::Null);
    }
    match component(&parts_of(value)?, &name.to_lowercase())? {
        Some(Value::Null) | None => {
            Err(anyhow!("Temporal value does not have requested component"))
        }
        Some(found) => Ok(found),
    }
}

/// Component `name` (lower case) of a date and time; NULL if the value has no
/// such part, and `None` if there is no such component.
fn component(parts: &TemporalParts, name: &str) -> Result<Option<Value>> {
    let of_date = |get: fn(NaiveDate) -> i64| -> Result<Option<Value>> {
        Ok(parts.date.map(|d| Value::Int(get(d))))
    };
    // A date begins at midnight, so it has these too.
    let of_time = |get: fn(NaiveTime) -> u32| -> Result<Option<Value>> {
        let time = parts.time.or(parts.date.map(|_| NaiveTime::MIN));
        Ok(time.map(|t| Value::Int(get(t).into())))
    };
    let of_offset =
        |get: fn(i32) -> Value| -> Result<Option<Value>> { Ok(offset_of(parts)?.map(get)) };
    let of_instant = |get: fn(DateTime<Utc>) -> i64| -> Result<Option<Value>> {
        Ok(match parts.date {
            Some(_) => Some(Value::Int(get(parts.utc()?.and_utc()))),
            None => None,
        })
    };
    let found: Result<Option<Value>> = match name {
        "year" => of_date(|d| d.year().into()),
        "month" => of_date(|d| d.month().into()),
        "day" => of_date(|d| d.day().into()),
        "quarter" => of_date(|d| d.quarter().into()),
        "week" => of_date(|d| d.iso_week().week().into()),
        "weekyear" => of_date(|d| d.iso_week().year().into()),
        "ordinalday" => of_date(|d| d.ordinal().into()),
        // ISO weekday: Monday = 1, Sunday = 7
        "dayofweek" | "weekday" => of_date(|d| d.weekday().number_from_monday().into()),
        "dayofquarter" => of_date(|d| day_of_quarter(d).into()),

        "hour" => of_time(|t| t.hour()),
        "minute" => of_time(|t| t.minute()),
        "second" => of_time(|t| t.second()),
        "millisecond" => of_time(|t| t.nanosecond() / 1_000_000),
        "microsecond" => of_time(|t| t.nanosecond() / 1_000),
        "nanosecond" => of_time(|t| t.nanosecond()),

        "timezone" => match parts.zone.and_then(|zone| zone.name()) {
            Some(name) => Ok(Some(Value::String(name.to_owned()))),
            None => of_offset(|s| Value::String(render_offset(s))),
        },
        "offset" => of_offset(|s| Value::String(render_offset(s))),
        "offsetminutes" => of_offset(|s| Value::Int((s / 60).into())),
        "offsetseconds" => of_offset(|s| Value::Int(s.into())),

        // Both round down, so -0.5 s is second -1.
        "epochseconds" => of_instant(|at| at.timestamp()),
        "epochmillis" => of_instant(|at| at.timestamp_millis()),
        _ => return Ok(None),
    };
    Ok(Some(found?.unwrap_or(Value::Null)))
}

/// A component of text that spells a date or a time, like `'12:30'.hour`.
///
/// # Errors
///
/// Fails if the text spells neither, or `component` is no component.
pub fn eval_temporal_accessor(temporal_str: &str, component: &str) -> Result<Value> {
    accessor(&TemporalParts::parse(temporal_str)?, component)
}

fn accessor(parts: &TemporalParts, name: &str) -> Result<Value> {
    component(parts, &name.to_lowercase())?
        .ok_or_else(|| anyhow!("Unknown temporal component: {}", name))
}

/// Evaluate a temporal component accessor on a `Value`.
///
/// A component the value has no part for, like the year of a time, is NULL. A
/// map, a node and a relationship answer with their own property of that name.
///
/// # Errors
///
/// Fails for any other value that is no date or time, nor text of one, and for
/// a name that is no component.
pub fn eval_temporal_accessor_value(val: &Value, component: &str) -> Result<Value> {
    match val {
        Value::Null => Ok(Value::Null),
        // A property may be called like a component: `n.year` of a node a
        // clause of the same statement made, `m.year` of a map.
        Value::Map(_) | Value::Node(_) | Value::Edge(_) => {
            let own = crate::row_eval::node::property(&Cow::Borrowed(val), component)?;
            Ok(own.map_or(Value::Null, Cow::into_owned))
        }
        Value::Temporal(TemporalValue::DateTime { offset_seconds, .. })
            if !component.eq_ignore_ascii_case("timezone") =>
        {
            // At the offset the value has, whatever its zone's is by now.
            let parts = TemporalParts {
                zone: Some(TimezoneInfo::east(*offset_seconds)?),
                ..parts_of(val)?
            };
            accessor(&parts, component)
        }
        Value::Temporal(_) | Value::String(_) => accessor(&parts_of(val)?, component),
        _ => Err(anyhow!(
            "Cannot access temporal property '{}' on non-temporal value",
            component
        )),
    }
}

/// Check if a property name is a valid temporal accessor.
pub fn is_temporal_accessor(property: &str) -> bool {
    let property_lower = property.to_lowercase();
    matches!(
        property_lower.as_str(),
        "year"
            | "month"
            | "day"
            | "hour"
            | "minute"
            | "second"
            | "quarter"
            | "week"
            | "weekyear"
            | "ordinalday"
            | "dayofweek"
            | "weekday"
            | "dayofquarter"
            | "millisecond"
            | "microsecond"
            | "nanosecond"
            | "timezone"
            | "offset"
            | "offsetminutes"
            | "offsetseconds"
            | "epochseconds"
            | "epochmillis"
    )
}

/// Check if a string looks like a temporal value (date, time, datetime).
pub fn is_temporal_string(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.len() < 8 {
        return false;
    }

    // Date pattern: YYYY-MM-DD
    (bytes.len() >= 10 && bytes[4] == b'-' && bytes[7] == b'-')
    // Time pattern: HH:MM:SS
    || (bytes[2] == b':' && bytes[5] == b':')
    // Duration pattern: starts with P
    || (bytes[0] == b'P' || bytes[0] == b'p')
}

/// Check if a string looks like a duration value.
pub fn is_duration_string(s: &str) -> bool {
    s.starts_with(['P', 'p'])
}

// ============================================================================
// Duration Component Accessors
// ============================================================================

/// Evaluate a duration component accessor using Euclidean division.
///
/// Uses `div_euclid()` / `rem_euclid()` so remainders are always non-negative,
/// matching the TCK expectations for negative durations.
///
/// # Errors
///
/// Fails if the text is no duration, or `component` is no component.
pub fn eval_duration_accessor(duration_str: &str, component: &str) -> Result<Value> {
    let duration = parse_duration(duration_str)?;
    let component_lower = component.to_lowercase();

    let total_months = duration.months;
    let total_nanos = duration.nanos;
    let total_secs = total_nanos.div_euclid(NANOS_PER_SECOND);

    match component_lower.as_str() {
        // Total components (converted to that unit)
        "years" => Ok(Value::Int(total_months.div_euclid(12))),
        "quarters" => Ok(Value::Int(total_months.div_euclid(3))),
        "months" => Ok(Value::Int(total_months)),
        "weeks" => Ok(Value::Int(duration.days.div_euclid(7))),
        "days" => Ok(Value::Int(duration.days)),
        "hours" => Ok(Value::Int(total_secs.div_euclid(3600))),
        "minutes" => Ok(Value::Int(total_secs.div_euclid(60))),
        "seconds" => Ok(Value::Int(total_secs)),
        "milliseconds" => Ok(Value::Int(total_nanos.div_euclid(1_000_000))),
        "microseconds" => Ok(Value::Int(total_nanos.div_euclid(1_000))),
        "nanoseconds" => Ok(Value::Int(total_nanos)),

        // "Of" accessors (remainder within larger unit) using Euclidean remainder
        "quartersofyear" => Ok(Value::Int(total_months.rem_euclid(12) / 3)),
        "monthsofquarter" => Ok(Value::Int(total_months.rem_euclid(3))),
        "monthsofyear" => Ok(Value::Int(total_months.rem_euclid(12))),
        "daysofweek" => Ok(Value::Int(duration.days.rem_euclid(7))),
        "hoursofday" => Ok(Value::Int(total_secs.div_euclid(3600).rem_euclid(24))),
        "minutesofhour" => Ok(Value::Int(total_secs.div_euclid(60).rem_euclid(60))),
        "secondsofminute" => Ok(Value::Int(total_secs.rem_euclid(60))),
        "millisecondsofsecond" => Ok(Value::Int(
            total_nanos.div_euclid(1_000_000).rem_euclid(1000),
        )),
        "microsecondsofsecond" => Ok(Value::Int(
            total_nanos.div_euclid(1_000).rem_euclid(1_000_000),
        )),
        "nanosecondsofsecond" => Ok(Value::Int(total_nanos.rem_euclid(NANOS_PER_SECOND))),

        _ => Err(anyhow!("Unknown duration component: {}", component)),
    }
}

/// Check if a property name is a valid duration accessor.
pub fn is_duration_accessor(property: &str) -> bool {
    let property_lower = property.to_lowercase();
    matches!(
        property_lower.as_str(),
        "years"
            | "quarters"
            | "months"
            | "weeks"
            | "days"
            | "hours"
            | "minutes"
            | "seconds"
            | "milliseconds"
            | "microseconds"
            | "nanoseconds"
            | "quartersofyear"
            | "monthsofquarter"
            | "monthsofyear"
            | "daysofweek"
            | "hoursofday"
            | "minutesofhour"
            | "secondsofminute"
            | "millisecondsofsecond"
            | "microsecondsofsecond"
            | "nanosecondsofsecond"
    )
}

// ============================================================================
// Map-argument keys
// ============================================================================

/// Date components a calendar map takes (`date({year, month, day})`, the week
/// and quarter forms, `ordinalDay`).
const DATE_COMPONENTS: &[&str] = &[
    "year",
    "month",
    "day",
    "week",
    "dayOfWeek",
    "quarter",
    "dayOfQuarter",
    "ordinalDay",
];

/// Time-of-day components a time map takes.
const TIME_COMPONENTS: &[&str] = &[
    "hour",
    "minute",
    "second",
    "millisecond",
    "microsecond",
    "nanosecond",
];

/// The components `duration({..})` takes (openCypher temporal proposal).
const DURATION_COMPONENTS: &[&str] = &[
    "years",
    "quarters",
    "months",
    "weeks",
    "days",
    "hours",
    "minutes",
    "seconds",
    "milliseconds",
    "microseconds",
    "nanoseconds",
];

/// Which temporal constructor a map argument is for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TemporalMapKind {
    Date,
    LocalTime,
    Time,
    LocalDateTime,
    DateTime,
    Duration,
}

impl TemporalMapKind {
    fn function(self) -> &'static str {
        match self {
            Self::Date => "date",
            Self::LocalTime => "localtime",
            Self::Time => "time",
            Self::LocalDateTime => "localdatetime",
            Self::DateTime => "datetime",
            Self::Duration => "duration",
        }
    }
}

/// An error for `key` of `function`'s map argument, reported to the caller as
/// an invalid argument.
fn map_key_error(
    function: &str,
    key: &str,
    kind: OptionErrorKind,
    detail: String,
) -> anyhow::Error {
    OptionError::new(format!("{function}()"), Some(key), kind, detail).into()
}

/// Refuses a key of a temporal constructor's map argument that no component
/// reads, and a component of the wrong type.
///
/// Before this check such a key was dropped and its default used
/// (`date({year: 2020, mnth: 3})` built 2020-01-01). The keys follow the
/// openCypher temporal proposal: calendar and time components, `timezone` for
/// the zoned types, the projection sources `date` / `time` / `datetime` (with
/// `weekYear` when projecting a date), and `epochSeconds` (with `nanosecond`)
/// or `epochMillis` for `datetime` / `localdatetime`, alone.
fn check_temporal_map(kind: TemporalMapKind, map: &HashMap<String, Value>) -> Result<()> {
    use TemporalMapKind as K;
    let function = kind.function();
    let projects_date = matches!(kind, K::Date | K::LocalDateTime | K::DateTime)
        && (map.contains_key("date") || map.contains_key("datetime"));
    const EPOCH_MILLIS: &[&str] = &["epochMillis"];
    const EPOCH_SECONDS: &[&str] = &["epochSeconds", "nanosecond"];
    let epoch: Option<&[&str]> = match kind {
        K::LocalDateTime | K::DateTime if map.contains_key("epochMillis") => Some(EPOCH_MILLIS),
        K::LocalDateTime | K::DateTime if map.contains_key("epochSeconds") => Some(EPOCH_SECONDS),
        _ => None,
    };
    let accepts = |key: &str| -> bool {
        if let Some(alone) = epoch {
            return alone.contains(&key);
        }
        let date = DATE_COMPONENTS.contains(&key) || (projects_date && key == "weekYear");
        let time = TIME_COMPONENTS.contains(&key);
        match kind {
            K::Date => date || key == "date",
            K::LocalTime => time || key == "time",
            K::Time => time || key == "time" || key == "timezone",
            K::LocalDateTime => date || time || matches!(key, "date" | "time" | "datetime"),
            K::DateTime => date || time || matches!(key, "date" | "time" | "datetime" | "timezone"),
            K::Duration => DURATION_COMPONENTS.contains(&key),
        }
    };
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    for key in keys {
        let value = &map[key];
        if !accepts(key) {
            let detail = match epoch {
                Some(alone) => format!(
                    "key '{key}' cannot be combined with '{}': an epoch is a complete instant",
                    alone[0]
                ),
                None => format!(
                    "unknown key '{key}' in the map argument; {function}() reads {}",
                    accepted_keys(kind, projects_date).join(", ")
                ),
            };
            return Err(map_key_error(
                function,
                key,
                OptionErrorKind::Unknown,
                detail,
            ));
        }
        let well_typed = match (key.as_str(), value) {
            (_, Value::Null) => true,
            ("date" | "time" | "datetime", _) => true,
            ("timezone", v) => matches!(v, Value::String(_)),
            (_, Value::Int(_)) => true,
            // Duration components cascade a fraction to the next smaller unit.
            (_, Value::Float(_)) => kind == K::Duration,
            _ => false,
        };
        if !well_typed {
            let want = match (key.as_str(), kind) {
                ("timezone", _) => "a string",
                (_, K::Duration) => "a number",
                _ => "an integer",
            };
            return Err(map_key_error(
                function,
                key,
                OptionErrorKind::WrongType,
                format!("key '{key}' must be {want}"),
            ));
        }
    }
    if epoch.is_none() && kind != K::Duration {
        check_component_combination(kind, map)?;
    }
    Ok(())
}

/// The date forms of a temporal map: each is one set of components naming a
/// day, listed most significant first (`year` belongs to every form).
const DATE_FORMS: &[(&str, &[&str])] = &[
    ("calendar date", &["month", "day"]),
    ("week date", &["week", "dayOfWeek"]),
    ("quarter date", &["quarter", "dayOfQuarter"]),
    ("ordinal date", &["ordinalDay"]),
];

/// Refuses a combination of components the openCypher temporal proposal does
/// not allow in a constructor map.
///
/// The proposal: "Omitted components are assumed to have their minimal
/// possible value. It is however not permitted to omit a value of higher
/// significance than one that has been specified", and the date part is one
/// of the calendar (`year`, `month`, `day`), week (`year`, `week`,
/// `dayOfWeek`) or ordinal (`year`, `ordinalDay`) sets; the TCK adds the
/// quarter set (`year`, `quarter`, `dayOfQuarter`). So:
///
/// - two date forms in one map are refused (`{year, month, week}` built the
///   week date and dropped `month`);
/// - without a projected date (`date` / `datetime` key), a form's smaller
///   component needs its larger one (`{year, day}` built January `day`);
/// - `weekYear` (projection only) needs `week`, and is not given with `year`;
/// - without a projected time (`time` / `datetime` key), `minute` needs
///   `hour`, `second` needs `minute`, and a sub-second component needs
///   `second`;
/// - a `localdatetime` / `datetime` with a time part names a whole day: a
///   complete date form or a projected date (as the proposal requires when
///   the parts are combined in a string).
///
/// A projected value supplies the components the map leaves out, so only the
/// form-mixing rules apply to the part it projects. A `null` component counts
/// as absent, as the builders treat it.
fn check_component_combination(kind: TemporalMapKind, map: &HashMap<String, Value>) -> Result<()> {
    use TemporalMapKind as K;
    let function = kind.function();
    let has = |key: &str| map.get(key).is_some_and(|v| !v.is_null());
    let refuse = |key: &str, detail: String| {
        Err(map_key_error(
            function,
            key,
            OptionErrorKind::Invalid,
            detail,
        ))
    };
    let has_date_part = matches!(kind, K::Date | K::LocalDateTime | K::DateTime);
    let has_time_part = matches!(
        kind,
        K::LocalTime | K::Time | K::LocalDateTime | K::DateTime
    );
    let date_base = has_date_part && (has("date") || has("datetime"));
    let time_base = has_time_part && (has("time") || has("datetime"));

    if has_date_part {
        let given: Vec<(&str, &str)> = DATE_FORMS
            .iter()
            .filter_map(|(form, keys)| keys.iter().copied().find(|k| has(k)).map(|k| (*form, k)))
            .collect();
        if let [(first_form, first_key), (second_form, second_key), ..] = given[..] {
            return refuse(
                second_key,
                format!(
                    "'{first_key}' ({first_form}) and '{second_key}' ({second_form}) cannot be \
                     combined: a date is given by one set of components, \
                     year/month/day, year/week/dayOfWeek, year/quarter/dayOfQuarter or \
                     year/ordinalDay"
                ),
            );
        }
        if has("weekYear") {
            if !has("week") {
                return refuse(
                    "weekYear",
                    "'weekYear' is the year of 'week' and needs 'week' beside it".to_string(),
                );
            }
            if has("year") {
                return refuse(
                    "weekYear",
                    "'year' and 'weekYear' cannot both be given: with 'week', 'year' is the \
                     week-based year; give one of them"
                        .to_string(),
                );
            }
        }
        if !date_base {
            for (form, keys) in DATE_FORMS {
                if let [larger, smaller] = keys[..]
                    && has(smaller)
                    && !has(larger)
                {
                    return refuse(
                        smaller,
                        format!(
                            "'{smaller}' needs '{larger}': a {form} may omit a smaller \
                             component, never a larger one than one it gives"
                        ),
                    );
                }
            }
        }
    }

    if has_time_part && !time_base {
        const ORDER: &[(&str, &str)] = &[
            ("minute", "hour"),
            ("second", "minute"),
            ("millisecond", "second"),
            ("microsecond", "second"),
            ("nanosecond", "second"),
        ];
        for (smaller, larger) in ORDER {
            if has(smaller) && !has(larger) {
                return refuse(
                    smaller,
                    format!(
                        "'{smaller}' needs '{larger}': a time may omit a smaller component, \
                         never a larger one than one it gives"
                    ),
                );
            }
        }
    }

    if matches!(kind, K::LocalDateTime | K::DateTime) && !date_base {
        let time_given = time_base || TIME_COMPONENTS.iter().any(|k| has(k));
        let complete = DATE_FORMS
            .iter()
            .any(|(_, keys)| keys.iter().all(|k| has(k)));
        if time_given && has("year") && !complete {
            let key = TIME_COMPONENTS
                .iter()
                .copied()
                .find(|k| has(k))
                .unwrap_or("time");
            return refuse(
                key,
                format!(
                    "'{key}' gives a time part, and a {function} with a time part needs a \
                     whole day: give year/month/day, year/week/dayOfWeek, \
                     year/quarter/dayOfQuarter or year/ordinalDay, or project one with 'date'"
                ),
            );
        }
    }
    Ok(())
}

/// The keys [`check_temporal_map`] accepts for `kind`, for its error message.
fn accepted_keys(kind: TemporalMapKind, projects_date: bool) -> Vec<&'static str> {
    use TemporalMapKind as K;
    let mut keys: Vec<&'static str> = Vec::new();
    let date = |keys: &mut Vec<&'static str>| {
        keys.extend_from_slice(DATE_COMPONENTS);
        if projects_date {
            keys.push("weekYear");
        }
    };
    match kind {
        K::Date => {
            date(&mut keys);
            keys.push("date");
        }
        K::LocalTime => {
            keys.extend_from_slice(TIME_COMPONENTS);
            keys.push("time");
        }
        K::Time => {
            keys.extend_from_slice(TIME_COMPONENTS);
            keys.extend_from_slice(&["time", "timezone"]);
        }
        K::LocalDateTime | K::DateTime => {
            date(&mut keys);
            keys.extend_from_slice(TIME_COMPONENTS);
            keys.extend_from_slice(&["date", "time", "datetime"]);
            if kind == K::DateTime {
                keys.push("timezone");
            }
            keys.extend_from_slice(&["epochSeconds", "epochMillis"]);
        }
        K::Duration => keys.extend_from_slice(DURATION_COMPONENTS),
    }
    keys
}

/// Refuses a key of a truncate adjustment map that the truncation does not
/// apply, and a non-map adjustment argument.
///
/// `type_name` is the truncated type (`date`, `time`, ...). A date adjustment
/// sets `dayOfWeek`, `month` or `day`; a time adjustment the time components
/// (and `timezone` for a zoned time); a date-time adjustment both, plus `year`.
fn truncate_adjustment<'a>(
    type_name: &str,
    arg: Option<&'a Value>,
) -> Result<Option<&'a HashMap<String, Value>>> {
    let function = format!("{type_name}.truncate");
    let map = match arg {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Map(m)) => m,
        Some(other) => {
            return Err(anyhow!(
                "{function}(): the third argument must be a map of components to set, got {other:?}"
            ));
        }
    };
    const DATE_SET: &[&str] = &["year", "month", "day", "dayOfWeek"];
    const ZONE: &[&str] = &["timezone"];
    let accepted: Vec<&str> = match type_name {
        "date" => vec!["dayOfWeek", "month", "day"],
        "localtime" => TIME_COMPONENTS.to_vec(),
        "time" => [TIME_COMPONENTS, ZONE].concat(),
        "localdatetime" => [DATE_SET, TIME_COMPONENTS].concat(),
        _ => [DATE_SET, TIME_COMPONENTS, ZONE].concat(),
    };
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    for key in keys {
        let value = &map[key];
        if !accepted.contains(&key.as_str()) {
            return Err(map_key_error(
                &function,
                key,
                OptionErrorKind::Unknown,
                format!(
                    "unknown key '{key}' in the adjustment map; {function}() sets {}",
                    accepted.join(", ")
                ),
            ));
        }
        let well_typed = match (key.as_str(), value) {
            (_, Value::Null) => true,
            ("timezone", v) => matches!(v, Value::String(_)),
            (_, v) => matches!(v, Value::Int(_)),
        };
        if !well_typed {
            let want = if key == "timezone" {
                "a string"
            } else {
                "an integer"
            };
            return Err(map_key_error(
                &function,
                key,
                OptionErrorKind::WrongType,
                format!("key '{key}' must be {want}"),
            ));
        }
    }
    Ok(Some(map))
}

// ============================================================================
// Reading components from maps
// ============================================================================

/// The integer `key` of a map, `default` if it is absent or NULL.
///
/// Narrowed here and nowhere else: `{month: 4294967297}` used to be January.
fn field<T: TryFrom<i64>>(map: &HashMap<String, Value>, key: &str, default: T) -> Result<T> {
    let Some(given) = map.get(key).and_then(Value::as_i64) else {
        return Ok(default);
    };
    T::try_from(given).map_err(|_| TemporalRangeError::new(format!("{key} {given}")).into())
}

/// How a map's sub-second components combine with those of the base time.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Subsecond {
    /// One given replaces all three: `{time: t, millisecond: 5}`.
    Replace,
    /// Each replaces its own digits, as after a truncation.
    Refine,
}

/// `base` with the components a map gives.
fn time_from_map(
    map: &HashMap<String, Value>,
    base: NaiveTime,
    subsecond: Subsecond,
) -> Result<NaiveTime> {
    let hour = field(map, "hour", base.hour())?;
    let minute = field(map, "minute", base.minute())?;
    let second = field(map, "second", base.second())?;

    let given = ["millisecond", "microsecond", "nanosecond"]
        .iter()
        .any(|key| map.contains_key(*key));
    let kept = if given && subsecond == Subsecond::Replace {
        0
    } else {
        i64::from(base.nanosecond())
    };
    let nanos = subsecond_nanos(
        field(map, "millisecond", kept / 1_000_000)?,
        field(map, "microsecond", kept / 1_000 % 1_000)?,
        field(map, "nanosecond", kept % 1_000)?,
    )?;
    NaiveTime::from_hms_nano_opt(hour, minute, second, nanos)
        .ok_or_else(|| anyhow!("Invalid time: hour={hour}, minute={minute}, second={second}"))
}

/// The `timezone` of a map.
fn zone_from_map(map: &HashMap<String, Value>) -> Result<Option<TimezoneInfo>> {
    map.get("timezone")
        .and_then(Value::as_str)
        .map(parse_timezone)
        .transpose()
}

// ============================================================================
// Date Constructor
// ============================================================================

fn eval_date(args: &[Value]) -> Result<Value> {
    match &args[0] {
        Value::String(s) => match TemporalParts::parse(s) {
            Ok(parts) => Ok(date_value(date_of(&parts)?)),
            // A year no date holds is carried as the text given.
            Err(_) if WideDate::parse(s).is_some() => Ok(args[0].clone()),
            Err(e) => Err(e),
        },
        Value::Temporal(_) => Ok(date_value(date_of(&parts_of(&args[0])?)?)),
        Value::Map(map) => {
            check_temporal_map(TemporalMapKind::Date, map)?;
            Ok(date_value(date_from_map(map)?))
        }
        Value::Null => Ok(Value::Null),
        _ => Err(anyhow!("date() expects a string or map argument")),
    }
}

/// The date a map gives, from its `date` or its components.
fn date_from_map(map: &HashMap<String, Value>) -> Result<NaiveDate> {
    match map.get("date") {
        Some(source) => build_date_from_projection(map, date_of(&parts_of(source)?)?),
        None => build_date_from_map(map),
    }
}

/// Build a NaiveDate from projection map, using source_date for defaults.
///
/// Supports multiple override modes:
/// - Week-based: override week, dayOfWeek (uses weekYear from source)
/// - Ordinal: override ordinalDay (uses year from source)
/// - Quarter: override quarter, dayOfQuarter (uses year from source)
/// - Calendar: override year, month, day (defaults from source)
fn build_date_from_projection(
    map: &HashMap<String, Value>,
    source_date: NaiveDate,
) -> Result<NaiveDate> {
    // Week-based: {date: other, week: 2, dayOfWeek: 3}. Beside `week`, `year`
    // is the week-based year, as in `{year: 1984, week: 10}` (it used to be
    // dropped here); `check_component_combination` refuses it with `weekYear`.
    if map.contains_key("week") {
        let year = field(map, "year", source_date.iso_week().year())?;
        let week_year = field(map, "weekYear", year)?;
        let day = field(map, "dayOfWeek", source_date.weekday().number_from_monday())?;
        return build_date_from_week(week_year, field(map, "week", 1)?, day);
    }

    let year = field(map, "year", source_date.year())?;

    // Ordinal: {date: other, ordinalDay: 202}
    if map.contains_key("ordinalDay") {
        return build_date_from_ordinal(year, field(map, "ordinalDay", source_date.ordinal())?);
    }

    // Quarter: {date: other, quarter: 3, dayOfQuarter: 45}
    if map.contains_key("quarter") {
        let day = field(map, "dayOfQuarter", day_of_quarter(source_date))?;
        return build_date_from_quarter(year, field(map, "quarter", 1)?, day);
    }

    // Calendar-based: year, month, day with defaults from source
    build_date_from_calendar(
        year,
        field(map, "month", source_date.month())?,
        field(map, "day", source_date.day())?,
    )
}

/// Build a NaiveDate from map fields.
///
/// Supports multiple construction modes:
/// - Calendar: year, month, day
/// - Week-based: year, week, dayOfWeek
/// - Ordinal: year, ordinalDay
/// - Quarter: year, quarter, dayOfQuarter
fn build_date_from_map(map: &HashMap<String, Value>) -> Result<NaiveDate> {
    let has = |key: &str| map.get(key).and_then(Value::as_i64).is_some();
    // Extract year (required for all date map constructors)
    if !has("year") {
        return Err(anyhow!("date/datetime map requires 'year' field"));
    }
    let year = field(map, "year", 0)?;

    // Week-based: {year: 1984, week: 10, dayOfWeek: 3}
    if has("week") {
        return build_date_from_week(year, field(map, "week", 1)?, field(map, "dayOfWeek", 1)?);
    }

    // Ordinal: {year: 1984, ordinalDay: 202}
    if has("ordinalDay") {
        return build_date_from_ordinal(year, field(map, "ordinalDay", 1)?);
    }

    // Quarter: {year: 1984, quarter: 3, dayOfQuarter: 45}
    if has("quarter") {
        return build_date_from_quarter(
            year,
            field(map, "quarter", 1)?,
            field(map, "dayOfQuarter", 1)?,
        );
    }

    // Calendar: standard year/month/day (with defaults)
    build_date_from_calendar(year, field(map, "month", 1)?, field(map, "day", 1)?)
}

fn build_date_from_calendar(year: i32, month: u32, day: u32) -> Result<NaiveDate> {
    NaiveDate::from_ymd_opt(year, month, day)
        .ok_or_else(|| anyhow!("Invalid date: year={year}, month={month}, day={day}"))
}

fn build_date_from_ordinal(year: i32, ordinal: u32) -> Result<NaiveDate> {
    NaiveDate::from_yo_opt(year, ordinal)
        .ok_or_else(|| anyhow!("Invalid ordinal day: {ordinal} for year {year}"))
}

/// The Monday of week 1 of a week-based year.
fn first_monday(week_year: i32) -> Result<NaiveDate> {
    // January 4th is always in week 1.
    let jan4 = NaiveDate::from_ymd_opt(week_year, 1, 4)
        .ok_or_else(|| anyhow!("Invalid year: {week_year}"))?;
    Ok(add_days(
        jan4,
        -i64::from(jan4.weekday().num_days_from_monday()),
    )?)
}

/// Build date from ISO week number (returns NaiveDate).
fn build_date_from_week(year: i32, week: u32, day_of_week: u32) -> Result<NaiveDate> {
    if !(1..=53).contains(&week) {
        return Err(anyhow!("Week must be between 1 and 53"));
    }
    check_day_of_week(day_of_week)?;
    let days_offset = i64::from((week - 1) * 7 + (day_of_week - 1));
    Ok(add_days(first_monday(year)?, days_offset)?)
}

fn check_day_of_week(day_of_week: u32) -> Result<()> {
    if (1..=7).contains(&day_of_week) {
        return Ok(());
    }
    Err(anyhow!("Day of week must be between 1 and 7"))
}

/// The first day of the quarter `date` is in.
fn quarter_start(date: NaiveDate) -> NaiveDate {
    NaiveDate::from_ymd_opt(date.year(), (date.month() - 1) / 3 * 3 + 1, 1)
        .expect("the first of a month of an existing year exists")
}

/// Compute the 1-based day-of-quarter for a given date.
fn day_of_quarter(date: NaiveDate) -> u32 {
    date.ordinal() - quarter_start(date).ordinal() + 1
}

/// Build date from quarter and day of quarter (returns NaiveDate).
fn build_date_from_quarter(year: i32, quarter: u32, day_of_quarter: u32) -> Result<NaiveDate> {
    if !(1..=4).contains(&quarter) {
        return Err(anyhow!("Quarter must be between 1 and 4"));
    }
    let start = build_date_from_calendar(year, (quarter - 1) * 3 + 1, 1)?;
    // The day is counted from 1, and must not leave the quarter.
    add_days(start, i64::from(day_of_quarter) - 1)
        .ok()
        .filter(|date| quarter_start(*date) == start)
        .ok_or_else(|| anyhow!("Day {day_of_quarter} is out of range for quarter {quarter}"))
}

// ============================================================================
// Time Constructors
// ============================================================================

fn eval_time(args: &[Value]) -> Result<Value> {
    match &args[0] {
        Value::String(_) | Value::Temporal(_) => {
            let parts = time_parts_of(&args[0])?;
            let time = parts
                .time
                .ok_or_else(|| anyhow!("time(): the value has no time component"))?;
            Ok(time_value(time, offset_of(&parts)?.unwrap_or(0)))
        }
        Value::Map(map) => {
            check_temporal_map(TemporalMapKind::Time, map)?;
            eval_time_from_map(map, true)
        }
        Value::Null => Ok(Value::Null),
        _ => Err(anyhow!("time() expects a string or map argument")),
    }
}

fn eval_localtime(args: &[Value]) -> Result<Value> {
    match &args[0] {
        Value::String(_) | Value::Temporal(_) => time_parts_of(&args[0])?
            .time
            .map(local_time_value)
            .ok_or_else(|| anyhow!("localtime(): the value has no time component")),
        Value::Map(map) => {
            check_temporal_map(TemporalMapKind::LocalTime, map)?;
            eval_time_from_map(map, false)
        }
        Value::Null => Ok(Value::Null),
        _ => Err(anyhow!("localtime() expects a string or map argument")),
    }
}

/// `time({..})` or `localtime({..})`, from components or another value.
fn eval_time_from_map(map: &HashMap<String, Value>, with_timezone: bool) -> Result<Value> {
    let source = map.get("time").map(time_parts_of).transpose()?;
    let base = source.as_ref().map_or(NaiveTime::MIN, time_of);
    let time = time_from_map(map, base, Subsecond::Replace)?;
    if !with_timezone {
        return Ok(local_time_value(time));
    }

    let source_offset = match &source {
        Some(parts) => offset_of(parts)?,
        None => None,
    };
    let Some(zone) = zone_from_map(map)? else {
        return Ok(time_value(time, source_offset.unwrap_or(0)));
    };
    let date = source
        .and_then(|parts| parts.date)
        .unwrap_or_else(|| now().date_naive());
    let offset_seconds = zone.offset_seconds_on(date)?;
    let nanos = nanos_of_day(time);
    Ok(Value::Temporal(TemporalValue::Time {
        // A time with an offset moves to the new one; without, it is given it.
        nanos_since_midnight: match source_offset {
            Some(from) => reoffset_time(nanos, from, offset_seconds),
            None => nanos,
        },
        offset_seconds,
    }))
}

// ============================================================================
// Datetime Constructors
// ============================================================================

fn eval_datetime(args: &[Value]) -> Result<Value> {
    match &args[0] {
        Value::Temporal(TemporalValue::DateTime { .. }) => Ok(args[0].clone()),
        Value::String(_) | Value::Temporal(_) => {
            let parts = parts_of(&args[0])?;
            datetime_value(
                date_of(&parts)?.and_time(time_of(&parts)),
                parts.zone.as_ref(),
            )
        }
        Value::Map(map) => {
            check_temporal_map(TemporalMapKind::DateTime, map)?;
            eval_datetime_from_map(map, true)
        }
        Value::Null => Ok(Value::Null),
        _ => Err(anyhow!("datetime() expects a string or map argument")),
    }
}

fn eval_localdatetime(args: &[Value]) -> Result<Value> {
    let local = |parts: TemporalParts| -> Result<Value> {
        Ok(local_datetime_value(
            date_of(&parts)?.and_time(time_of(&parts)),
        ))
    };
    match &args[0] {
        Value::String(s) => match TemporalParts::parse(s) {
            Ok(parts) => local(parts),
            // A year no date holds is carried as the text given.
            Err(_) if WideDateTime::parse(s).is_some() => Ok(args[0].clone()),
            Err(e) => Err(e),
        },
        // Cross-type: extract date+time, strip timezone
        Value::Temporal(_) => local(parts_of(&args[0])?),
        Value::Map(map) => {
            check_temporal_map(TemporalMapKind::LocalDateTime, map)?;
            eval_datetime_from_map(map, false)
        }
        Value::Null => Ok(Value::Null),
        _ => Err(anyhow!("localdatetime() expects a string or map argument")),
    }
}

/// The instant described by `epochMillis` or `epochSeconds`, if either is given.
///
/// `Ok(None)` when the map uses neither, which leaves the calendar-based forms
/// untouched — a map with no epoch field and no `year` must still be the error it
/// was.
///
/// `epochSeconds` may be refined by a `nanosecond` field;
/// `epochMillis` already carries sub-second precision and ignores it. Both are
/// UTC by definition, and count down from 1970 for a negative number: `-1`
/// millisecond is 1969-12-31T23:59:59.999.
fn datetime_from_epoch_fields(map: &HashMap<String, Value>) -> Result<Option<NaiveDateTime>> {
    let given = |key: &str| map.get(key).and_then(Value::as_i64);
    if let Some(millis) = given("epochMillis") {
        return datetime_of_epoch_millis(millis).map(Some);
    }
    if let Some(seconds) = given("epochSeconds") {
        return datetime_of_epoch_seconds(seconds, field(map, "nanosecond", 0)?).map(Some);
    }
    Ok(None)
}

fn datetime_of_epoch_millis(millis: i64) -> Result<NaiveDateTime> {
    DateTime::from_timestamp_millis(millis)
        .map(|at| at.naive_utc())
        .ok_or_else(|| TemporalRangeError::new(format!("epochMillis {millis}")).into())
}

fn datetime_of_epoch_seconds(seconds: i64, nanosecond: i64) -> Result<NaiveDateTime> {
    DateTime::from_timestamp(seconds, subsecond_nanos(0, 0, nanosecond)?)
        .map(|at| at.naive_utc())
        .ok_or_else(|| TemporalRangeError::new(format!("epochSeconds {seconds}")).into())
}

/// `datetime({..})` or `localdatetime({..})`.
///
/// The date is that of `datetime` or `date`, the time and zone those of
/// `datetime` or `time`, each with the components given beside it.
fn eval_datetime_from_map(map: &HashMap<String, Value>, with_timezone: bool) -> Result<Value> {
    // An instant given as an offset from the Unix epoch. Checked before every
    // other form because it is complete on its own: there is no year/month/day to
    // combine it with, and the calendar path rejects a map without a `year`.
    if let Some(utc) = datetime_from_epoch_fields(map)? {
        return if with_timezone {
            datetime_value(utc, None)
        } else {
            Ok(local_datetime_value(utc))
        };
    }

    let (date, clock) = if let Some(source) = map.get("datetime") {
        let parts = parts_of(source)?;
        let date = build_date_from_projection(map, date_of(&parts)?)?;
        (date, Some(parts))
    } else {
        // The zone of a `date` is not that of the result: it has no time.
        let clock = map.get("time").map(time_parts_of).transpose()?;
        (date_from_map(map)?, clock)
    };
    let base = clock.as_ref().map_or(NaiveTime::MIN, time_of);
    let local = date.and_time(time_from_map(map, base, Subsecond::Replace)?);
    if !with_timezone {
        return Ok(local_datetime_value(local));
    }

    let source = clock.and_then(|parts| parts.zone);
    match (zone_from_map(map)?, source) {
        // The instant of the source, on the clock of the zone asked for.
        (Some(target), Some(source)) => {
            let offset = source.offset_for_local(&local)?.local_minus_utc();
            datetime_value_at(add_seconds(local, -i64::from(offset))?, &target)
        }
        // A zone given to a time that had none; UTC if there is no zone at all.
        (target, source) => datetime_value(local, target.or(source).as_ref()),
    }
}

// ============================================================================
// Duration Constructor
// ============================================================================

fn eval_duration(args: &[Value]) -> Result<Value> {
    if args.len() != 1 {
        return Err(anyhow!("duration() requires 1 argument"));
    }

    match &args[0] {
        Value::String(s) => Ok(parse_duration(s)?.to_temporal_value()),
        Value::Temporal(TemporalValue::Duration { .. }) => Ok(args[0].clone()),
        Value::Map(map) => {
            check_temporal_map(TemporalMapKind::Duration, map)?;
            eval_duration_from_map(map)
        }
        Value::Int(micros) => Ok(CypherDuration::from_micros(*micros).to_temporal_value()),
        Value::Null => Ok(Value::Null),
        _ => Err(anyhow!(
            "duration() expects a string, a map, or an integer of microseconds"
        )),
    }
}

/// Build duration from a map with fractional cascading.
///
/// What is left of a month becomes days and time at the average Gregorian
/// month, what is left of a day time: `months: 5.5` is `P5M15DT5H14M33S`.
fn eval_duration_from_map(map: &HashMap<String, Value>) -> Result<Value> {
    const HOUR: i64 = 3_600 * NANOS_PER_SECOND;
    const UNITS: [(&str, DurationUnit); 11] = [
        ("years", DurationUnit::Months(12)),
        ("quarters", DurationUnit::Months(3)),
        ("months", DurationUnit::Months(1)),
        ("weeks", DurationUnit::Days(7)),
        ("days", DurationUnit::Days(1)),
        ("hours", DurationUnit::Nanos(HOUR)),
        ("minutes", DurationUnit::Nanos(HOUR / 60)),
        ("seconds", DurationUnit::Nanos(NANOS_PER_SECOND)),
        ("milliseconds", DurationUnit::Nanos(1_000_000)),
        ("microseconds", DurationUnit::Nanos(1_000)),
        ("nanoseconds", DurationUnit::Nanos(1)),
    ];
    let mut parts = DurationParts::default();
    for (key, unit) in UNITS {
        let count = match map.get(key) {
            Some(Value::Int(count)) => Decimal::from(*count),
            Some(Value::Float(count)) => Decimal::from_f64(*count)
                .ok_or_else(|| TemporalRangeError::new(format!("{key} {count}")))?,
            // Absent or NULL: `check_temporal_map` refused every other type.
            _ => continue,
        };
        parts.add(count, unit)?;
    }
    Ok(parts.finish()?.to_temporal_value())
}

// ============================================================================
// Epoch Functions
// ============================================================================

fn eval_datetime_fromepoch(args: &[Value]) -> Result<Value> {
    let seconds = args
        .first()
        .and_then(|v| v.as_i64())
        .ok_or_else(|| anyhow!("datetime.fromepoch requires seconds argument"))?;
    let nanos = match args.get(1) {
        None => 0,
        Some(Value::Null) => return Ok(Value::Null),
        Some(nanos) => nanos
            .as_i64()
            .ok_or_else(|| anyhow!("datetime.fromepoch: nanoseconds must be an integer"))?,
    };
    datetime_value(datetime_of_epoch_seconds(seconds, nanos)?, None)
}

fn eval_datetime_fromepochmillis(args: &[Value]) -> Result<Value> {
    let millis = args
        .first()
        .and_then(|v| v.as_i64())
        .ok_or_else(|| anyhow!("datetime.fromepochmillis requires milliseconds argument"))?;
    datetime_value(datetime_of_epoch_millis(millis)?, None)
}

// ============================================================================
// Truncate Functions
// ============================================================================

fn eval_truncate(type_name: &str, args: &[Value]) -> Result<Value> {
    if args.is_empty() {
        return Err(anyhow!(
            "{}.truncate requires at least a unit argument",
            type_name
        ));
    }

    // Of a missing unit or value it is null. Only without the argument is it
    // the current time that is truncated.
    if args.iter().take(2).any(Value::is_null) {
        return Ok(Value::Null);
    }

    let unit = args
        .first()
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("truncate requires unit as first argument"))?;

    // The current time as `localtime()` and the others give it: truncated in
    // UTC, `localtime.truncate('hour')` was hours away from `localtime()`.
    let current;
    let temporal = match args.get(1) {
        Some(value) => value,
        None => {
            current = now_value(&type_name.to_uppercase(), now())?;
            &current
        }
    };
    let adjust_map = truncate_adjustment(type_name, args.get(2))?;

    match type_name {
        "date" => truncate_date(unit, temporal, adjust_map),
        "time" => truncate_time(unit, temporal, adjust_map, true),
        "localtime" => truncate_time(unit, temporal, adjust_map, false),
        "datetime" | "localdatetime" => truncate_datetime(unit, temporal, adjust_map, type_name),
        _ => Err(anyhow!("Unknown truncate type: {}", type_name)),
    }
}

fn truncate_date(
    unit: &str,
    temporal: &Value,
    adjust_map: Option<&HashMap<String, Value>>,
) -> Result<Value> {
    let date = date_of(&parts_of(temporal)?)?;
    let truncated = truncate_date_to_unit(date, unit)?;
    Ok(date_value(match adjust_map {
        Some(map) => adjusted_date(truncated, map)?,
        None => truncated,
    }))
}

fn truncate_date_to_unit(date: NaiveDate, unit: &str) -> Result<NaiveDate> {
    // The first day of the span of `years` that `date` is in. Rounded down, so
    // that the millennium of the year -1 begins before it.
    let span = |years: i32| -> Result<NaiveDate> {
        NaiveDate::from_ymd_opt(date.year().div_euclid(years) * years, 1, 1)
            .ok_or_else(|| TemporalRangeError::new(format!("the {unit} of {date}")).into())
    };
    match unit.to_lowercase().as_str() {
        "millennium" => span(1_000),
        "century" => span(100),
        "decade" => span(10),
        "year" => span(1),
        "weekyear" => first_monday(date.iso_week().year()),
        "quarter" => Ok(quarter_start(date)),
        "month" => build_date_from_calendar(date.year(), date.month(), 1),
        "week" => Ok(add_days(
            date,
            -i64::from(date.weekday().num_days_from_monday()),
        )?),
        "day" => Ok(date),
        _ => Err(anyhow!("Unknown truncation unit for date: {}", unit)),
    }
}

/// `date` with the components of an adjustment map: those of the calendar
/// first, then the day in the week the result is in.
fn adjusted_date(date: NaiveDate, map: &HashMap<String, Value>) -> Result<NaiveDate> {
    let date = build_date_from_calendar(
        field(map, "year", date.year())?,
        field(map, "month", date.month())?,
        field(map, "day", date.day())?,
    )?;
    let today = date.weekday().number_from_monday();
    let day_of_week = field(map, "dayOfWeek", today)?;
    check_day_of_week(day_of_week)?;
    Ok(add_days(date, i64::from(day_of_week) - i64::from(today))?)
}

fn truncate_time(
    unit: &str,
    temporal: &Value,
    adjust_map: Option<&HashMap<String, Value>>,
    with_timezone: bool,
) -> Result<Value> {
    let parts = time_parts_of(temporal)?;
    let truncated = truncate_time_to_unit(time_of(&parts), unit)?;
    let (time, zone) = match adjust_map {
        Some(map) => (
            time_from_map(map, truncated, Subsecond::Refine)?,
            zone_from_map(map)?,
        ),
        None => (truncated, None),
    };
    if !with_timezone {
        return Ok(local_time_value(time));
    }
    let offset = match zone {
        // On the date of the value if it has one: today may lie on the other
        // side of a change to summer time.
        Some(zone) => {
            let date = parts.date.unwrap_or_else(|| now().date_naive());
            zone.offset_seconds_on(date)?
        }
        None => offset_of(&parts)?.unwrap_or(0),
    };
    Ok(time_value(time, offset))
}

fn truncate_time_to_unit(time: NaiveTime, unit: &str) -> Result<NaiveTime> {
    let (hour, minute, second, nanos) =
        (time.hour(), time.minute(), time.second(), time.nanosecond());
    let (minute, second, nanos) = match unit.to_lowercase().as_str() {
        "day" => return Ok(NaiveTime::MIN),
        "hour" => (0, 0, 0),
        "minute" => (minute, 0, 0),
        "second" => (minute, second, 0),
        "millisecond" => (minute, second, nanos - nanos % 1_000_000),
        "microsecond" => (minute, second, nanos - nanos % 1_000),
        _ => return Err(anyhow!("Unknown truncation unit for time: {}", unit)),
    };
    NaiveTime::from_hms_nano_opt(hour, minute, second, nanos)
        .ok_or_else(|| anyhow!("Invalid truncation"))
}

fn truncate_datetime(
    unit: &str,
    temporal: &Value,
    adjust_map: Option<&HashMap<String, Value>>,
    type_name: &str,
) -> Result<Value> {
    let parts = parts_of(temporal)?;
    let mut zone = parts.zone;
    let (mut date, mut time) = truncate_datetime_to_unit(date_of(&parts)?, time_of(&parts), unit)?;
    if let Some(map) = adjust_map {
        date = adjusted_date(date, map)?;
        time = time_from_map(map, time, Subsecond::Refine)?;
        zone = zone_from_map(map)?.or(zone);
    }
    let local = date.and_time(time);
    if type_name == "localdatetime" {
        Ok(local_datetime_value(local))
    } else {
        datetime_value(local, zone.as_ref())
    }
}

fn truncate_datetime_to_unit(
    date: NaiveDate,
    time: NaiveTime,
    unit: &str,
) -> Result<(NaiveDate, NaiveTime)> {
    match unit.to_lowercase().as_str() {
        // Date-level truncations reset time to midnight
        "millennium" | "century" | "decade" | "year" | "weekyear" | "quarter" | "month"
        | "week" | "day" => Ok((truncate_date_to_unit(date, unit)?, NaiveTime::MIN)),
        // Time-level truncations keep the date
        "hour" | "minute" | "second" | "millisecond" | "microsecond" => {
            Ok((date, truncate_time_to_unit(time, unit)?))
        }
        _ => Err(anyhow!("Unknown truncation unit: {}", unit)),
    }
}

// ============================================================================
// Duration Between Functions
// ============================================================================

/// One end of a `duration.between` and its relatives.
struct End {
    parts: TemporalParts,
    /// The date and time as written, on 1970-01-01 without a date.
    local: NaiveDateTime,
    /// The same in UTC; `local` without a zone.
    utc: NaiveDateTime,
    offset: Option<i32>,
}

impl End {
    fn of(value: &Value) -> Result<Self> {
        let parts = parts_of(value)?;
        let local = parts.date.unwrap_or_default().and_time(time_of(&parts));
        let offset = match value {
            // At the offset the value has, whatever its zone's is by now.
            Value::Temporal(TemporalValue::DateTime { offset_seconds, .. }) => {
                Some(*offset_seconds)
            }
            _ => offset_of(&parts)?,
        };
        let utc = add_seconds(local, -i64::from(offset.unwrap_or(0)))?;
        Ok(Self {
            parts,
            local,
            utc,
            offset,
        })
    }

    /// The named zone of a datetime, which knows of summer time.
    fn named_zone(&self) -> Option<TimezoneInfo> {
        self.parts
            .zone
            .filter(|zone| self.parts.date.is_some() && zone.name().is_some())
    }
}

/// Both ends on one clock: UTC if both have a zone, as written otherwise.
fn on_one_clock(start: &End, end: &End) -> (NaiveDateTime, NaiveDateTime) {
    if start.offset.is_some() && end.offset.is_some() {
        (start.utc, end.utc)
    } else {
        (start.local, end.local)
    }
}

/// The two arguments of `function`, or `None` if one is NULL.
fn two_ends<'a>(function: &str, args: &'a [Value]) -> Result<Option<(&'a Value, &'a Value)>> {
    let [start, end, ..] = args else {
        return Err(anyhow!("{function} requires two temporal arguments"));
    };
    Ok((!start.is_null() && !end.is_null()).then_some((start, end)))
}

fn time_only(nanos: i64) -> Value {
    CypherDuration::new(0, 0, nanos).to_temporal_value()
}

fn eval_duration_between(args: &[Value]) -> Result<Value> {
    let Some((from, to)) = two_ends("duration.between", args)? else {
        return Ok(Value::Null);
    };
    let (start, end) = match (End::of(from), End::of(to)) {
        (Ok(start), Ok(end)) => (start, end),
        (Err(e), _) | (_, Err(e)) => {
            // Years no date holds are carried as text, and their distance too.
            let wide = |value: &Value| WideDate::parse(&value.to_string());
            let (Some(start), Some(end)) = (wide(from), wide(to)) else {
                return Err(e);
            };
            let (months, days) = start.months_and_days_to(end);
            return Ok(Value::String(
                CypherDuration::new(months, days, 0).to_iso8601(),
            ));
        }
    };

    let (s, e) = on_one_clock(&start, &end);
    if start.parts.date.is_none() || end.parts.date.is_none() {
        return Ok(time_only(nanos_of_day(e.time()) - nanos_of_day(s.time())));
    }

    let months = months_between(s.date(), e.date());
    let after_months = add_months(s.date(), months)?.and_time(s.time());
    let rest = nanos_between(after_months, e)?;
    // Two datetimes are months and time apart, anything else days too.
    let (days, nanos) = if start.parts.time.is_some() && end.parts.time.is_some() {
        (0, rest)
    } else {
        (rest / NANOS_PER_DAY, rest % NANOS_PER_DAY)
    };
    Ok(CypherDuration::new(months, days, nanos).to_temporal_value())
}

fn eval_duration_in_months(args: &[Value]) -> Result<Value> {
    let Some((from, to)) = two_ends("duration.inMonths", args)? else {
        return Ok(Value::Null);
    };
    let (start, end) = (End::of(from)?, End::of(to)?);
    if start.parts.date.is_none() || end.parts.date.is_none() {
        return Ok(CypherDuration::default().to_temporal_value());
    }
    let (s, e) = on_one_clock(&start, &end);
    let mut months = months_between(s.date(), e.date());
    // When both fall on the same day of the month, the time tells whether the
    // last month is whole: 2018-07-21T00:00 to 2016-07-21T21:40 is 23 months.
    if s.day() == e.day() {
        if months > 0 && e.time() < s.time() {
            months -= 1;
        } else if months < 0 && e.time() > s.time() {
            months += 1;
        }
    }
    Ok(CypherDuration::new(months, 0, 0).to_temporal_value())
}

fn eval_duration_in_days(args: &[Value]) -> Result<Value> {
    let Some((from, to)) = two_ends("duration.inDays", args)? else {
        return Ok(Value::Null);
    };
    let (start, end) = (End::of(from)?, End::of(to)?);
    if start.parts.date.is_none() || end.parts.date.is_none() {
        return Ok(CypherDuration::default().to_temporal_value());
    }
    let (s, e) = on_one_clock(&start, &end);
    // Whole days, toward zero; counted without nanoseconds, which end at 292
    // years.
    let days = e.signed_duration_since(s).num_days();
    Ok(CypherDuration::new(0, days, 0).to_temporal_value())
}

/// `local` on the clock of `zone`, in UTC; an hour later where it is skipped.
fn to_utc_in(zone: &TimezoneInfo, local: NaiveDateTime) -> Result<NaiveDateTime> {
    let (local, offset) = match zone.offset_for_local(&local) {
        Ok(offset) => (local, offset),
        Err(_) => {
            let later = add_seconds(local, 3_600)?;
            (later, zone.offset_for_local(&later)?)
        }
    };
    Ok(add_seconds(local, -i64::from(offset.local_minus_utc()))?)
}

fn eval_duration_in_seconds(args: &[Value]) -> Result<Value> {
    let Some((from, to)) = two_ends("duration.inSeconds", args)? else {
        return Ok(Value::Null);
    };
    let (start, end) = match (End::of(from), End::of(to)) {
        (Ok(start), Ok(end)) => (start, end),
        (Err(e), _) | (_, Err(e)) => {
            let wide = |value: &Value| WideDateTime::parse(&value.to_string());
            let (Some(start), Some(end)) = (wide(from), wide(to)) else {
                return Err(e);
            };
            let nanos = end.nanos() - start.nanos();
            return Ok(i64::try_from(nanos)
                .map_or_else(|_| Value::String(render_wide_nanos(nanos)), time_only));
        }
    };

    // Beside a datetime in a named zone, one without a zone is read on the
    // clock of that zone, and a time without a date on that datetime's day.
    if let Some(zone) = start.named_zone().or(end.named_zone()) {
        let day = match (start.parts.date, end.parts.date) {
            (Some(_), Some(_)) => None,
            (day, other) => day.or(other),
        };
        let utc = |at: &End| match day {
            None if at.offset.is_some() => Ok(at.utc),
            None => to_utc_in(&zone, at.local),
            Some(day) => to_utc_in(&zone, day.and_time(at.local.time())),
        };
        return Ok(time_only(nanos_between(utc(&start)?, utc(&end)?)?));
    }

    let (s, e) = on_one_clock(&start, &end);
    Ok(time_only(
        if start.parts.date.is_some() && end.parts.date.is_some() {
            nanos_between(s, e)?
        } else {
            nanos_of_day(e.time()) - nanos_of_day(s.time())
        },
    ))
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    const MICROS_PER_MINUTE: i64 = 60_000_000;
    const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
    const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;

    /// Every place that cuts a temporal string by position is given one with
    /// a multi-byte character at every position, whole and truncated.
    #[test]
    fn multi_byte_characters_never_split() {
        let shapes = [
            "2020-01-02",
            "2020-01-02T03:04:05.123456789+01:00:00[Europe/Paris]",
            "20200102T030405.123456789+0100",
            "2020-W10-3",
            "2020W103",
            "2020-010",
            "2020010",
            "12:30:45.123456789-01:30",
            "123045.123456789Z",
            "12:30[",
            "P2020-01-02T03:04:05",
            "P1Y2M3W4DT5H6M7.5S",
        ];
        for shape in shapes {
            for at in 0..=shape.len() {
                for (inserted, rest) in [("\u{e9}", at), ("\u{20ac}", at), ("\u{e9}", at + 1)] {
                    let rest = shape.get(rest..).unwrap_or_default();
                    for text in [
                        format!("{}{inserted}{rest}", &shape[..at]),
                        format!("{}{inserted}", &shape[..at]),
                        shape[..at].to_string(),
                    ] {
                        let _ = classify_temporal(&text);
                        let value = Value::String(text);
                        for function in [
                            "DATE",
                            "TIME",
                            "LOCALTIME",
                            "DATETIME",
                            "LOCALDATETIME",
                            "DURATION",
                        ] {
                            // Whatever the answer, it is one.
                            let _ = eval_datetime_function(function, std::slice::from_ref(&value));
                        }
                    }
                }
            }
        }
    }

    /// A duration no component can hold, or a date none can reach, is an error.
    #[test]
    fn out_of_range_arithmetic_is_an_error() {
        let day = NaiveDate::from_ymd_opt(2020, 1, 31).unwrap();
        assert_eq!(
            add_months(day, 1).unwrap(),
            NaiveDate::from_ymd_opt(2020, 2, 29).unwrap()
        );
        // 2^32 years: the year comes back to 2020 when narrowed to 32 bits.
        for months in [i64::MIN, -12 * 300_000, 12 * 300_000, 12 << 32, i64::MAX] {
            assert!(add_months(day, months).is_err(), "{months} months");
        }
        for days in [i64::MIN, -200_000_000, 200_000_000, i64::MAX] {
            assert!(add_days(day, days).is_err(), "{days} days");
        }
        assert!(CypherDuration::new(i64::MIN, 0, 0).negate().is_err());
        assert!(CypherDuration::new(i64::MAX, 0, 0).to_micros().is_err());
        for micros in [i64::MIN, -86_400_000_001, -1, 0, 86_400_000_001, i64::MAX] {
            let there_and_back = CypherDuration::from_micros(micros).to_micros();
            assert_eq!(there_and_back.unwrap(), micros);
        }
        for text in [
            "P9223372036854775807Y",
            "P9223372036854774784M9223372036854774784M",
            "P9223372036854775808D",
            "P4294967296M",
            "P4294967296D",
            "PT9223372037S",
            "P9223372036854775807-01-01",
        ] {
            assert!(parse_duration(text).is_err(), "{text}");
        }
    }

    /// `datetime()` / `localdatetime()` filled a missing date component from
    /// `Utc::now()`, so `datetime(localtime('12:00'))` answered with today's
    /// date — the same query gave a different answer tomorrow. `time()` errors
    /// on the mirror-image case (a value with no *time* component); these now
    /// match it. Note the neighbouring `to_time().unwrap_or(midnight)` is NOT
    /// the same shape and is deliberately left alone: a date does imply
    /// midnight, so `datetime(date(..))` must still succeed.
    #[test]
    fn datetime_of_a_time_only_value_errors_rather_than_borrowing_todays_date() {
        let local_time = Value::Temporal(TemporalValue::LocalTime {
            nanos_since_midnight: 12 * 3_600 * 1_000_000_000,
        });
        let offset_time = Value::Temporal(TemporalValue::Time {
            nanos_since_midnight: 12 * 3_600 * 1_000_000_000,
            offset_seconds: 0,
        });

        // Sanity: the function names must actually resolve, or every
        // `is_err()` below would pass for free on an unknown-function error.
        for func in ["DATETIME", "LOCALDATETIME"] {
            let ok = eval_datetime_function(
                func,
                &[Value::Temporal(TemporalValue::Date {
                    days_since_epoch: 19_000,
                })],
            );
            assert!(ok.is_ok(), "{func} must be a known function; got {ok:?}");
        }

        for (name, arg) in [("localtime", &local_time), ("time", &offset_time)] {
            for func in ["DATETIME", "LOCALDATETIME"] {
                let got = eval_datetime_function(func, std::slice::from_ref(arg));
                assert!(
                    got.is_err(),
                    "{func}({name}(..)) must error — it used to substitute \
                     today's wall-clock date, making the query answer \
                     differently tomorrow. Got {got:?}"
                );
            }
        }

        // A value that DOES carry a date still converts: midnight is the
        // defined time for a bare date, unlike a fabricated date for a time.
        let date = Value::Temporal(TemporalValue::Date {
            days_since_epoch: 19_000,
        });
        assert!(
            eval_datetime_function("DATETIME", &[date]).is_ok(),
            "datetime(date(..)) must still succeed"
        );
    }

    /// `truncate_time` discarded the value's own date and used
    /// `Utc::now().date_naive()` for every `Temporal`, so a named timezone's
    /// offset was resolved against today rather than against the value's date
    /// — the wrong side of a DST boundary. Text was read with its date already.
    ///
    /// Asserting a specific offset would make this test depend on the day it
    /// runs. Instead: two values six months apart in a DST-observing zone must
    /// resolve to *different* offsets. With the bug both used today's date and
    /// produced the same one, whatever today happened to be.
    #[test]
    fn truncating_resolves_a_named_timezone_against_the_values_own_date() {
        let at = |y, m, d| {
            let ndt = NaiveDate::from_ymd_opt(y, m, d)
                .unwrap()
                .and_hms_opt(12, 0, 0)
                .unwrap();
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: ndt.and_utc().timestamp_nanos_opt().unwrap(),
                offset_seconds: 0,
                timezone_name: None,
            })
        };
        let tz: HashMap<String, Value> = [(
            "timezone".to_string(),
            Value::String("America/New_York".to_string()),
        )]
        .into_iter()
        .collect();

        let offset_of = |v: &Value| -> i32 {
            let out = truncate_time("hour", v, Some(&tz), true).expect("truncate should succeed");
            match out {
                Value::Temporal(TemporalValue::Time { offset_seconds, .. }) => offset_seconds,
                Value::Temporal(TemporalValue::DateTime { offset_seconds, .. }) => offset_seconds,
                other => panic!("expected a time-shaped value, got {other:?}"),
            }
        };

        let winter = offset_of(&at(2020, 1, 15)); // EST, -05:00
        let summer = offset_of(&at(2020, 7, 15)); // EDT, -04:00
        assert_ne!(
            winter, summer,
            "a January and a July value in America/New_York must resolve to \
             different UTC offsets; getting the same one means the value's own \
             date was discarded in favour of the wall clock"
        );
        assert_eq!(winter - summer, -3_600, "EST is one hour behind EDT");
    }

    /// Helper to build a Value::Map from key-value pairs.
    fn map_val(pairs: Vec<(&str, Value)>) -> Value {
        Value::Map(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
    }

    #[test]
    fn test_parse_datetime_utc_accepts_bracketed_timezone_suffix() {
        let dt = parse_datetime_utc("2020-01-01T00:00Z[UTC]").unwrap();
        assert_eq!(dt.to_rfc3339(), "2020-01-01T00:00:00+00:00");

        let dt = parse_datetime_utc("2020-01-01T01:00:00+01:00[Europe/Paris]").unwrap();
        assert_eq!(dt.to_rfc3339(), "2020-01-01T00:00:00+00:00");
    }

    #[test]
    fn test_date_from_map_calendar() {
        let result = eval_date(&[map_val(vec![
            ("year", Value::Int(1984)),
            ("month", Value::Int(10)),
            ("day", Value::Int(11)),
        ])])
        .unwrap();
        assert_eq!(result.to_string(), "1984-10-11");
    }

    #[test]
    fn test_date_from_map_defaults() {
        let result = eval_date(&[map_val(vec![("year", Value::Int(1984))])]).unwrap();
        assert_eq!(result.to_string(), "1984-01-01");
    }

    #[test]
    fn test_date_from_week() {
        // Week 10, Wednesday (day 3) of 1984
        let result = eval_date(&[map_val(vec![
            ("year", Value::Int(1984)),
            ("week", Value::Int(10)),
            ("dayOfWeek", Value::Int(3)),
        ])])
        .unwrap();
        assert!(result.to_string().starts_with("1984-03"));
    }

    #[test]
    fn test_date_from_ordinal() {
        // Day 202 of 1984 (leap year)
        let result = eval_date(&[map_val(vec![
            ("year", Value::Int(1984)),
            ("ordinalDay", Value::Int(202)),
        ])])
        .unwrap();
        assert_eq!(result.to_string(), "1984-07-20");
    }

    #[test]
    fn test_date_from_quarter() {
        // Q3, day 45 of 1984
        let result = eval_date(&[map_val(vec![
            ("year", Value::Int(1984)),
            ("quarter", Value::Int(3)),
            ("dayOfQuarter", Value::Int(45)),
        ])])
        .unwrap();
        assert_eq!(result.to_string(), "1984-08-14");
    }

    #[test]
    fn test_time_from_map() {
        let result = eval_time(&[map_val(vec![
            ("hour", Value::Int(12)),
            ("minute", Value::Int(31)),
            ("second", Value::Int(14)),
        ])])
        .unwrap();
        assert_eq!(result.to_string(), "12:31:14Z");
    }

    #[test]
    fn test_time_from_map_with_nanos() {
        let result = eval_time(&[map_val(vec![
            ("hour", Value::Int(12)),
            ("minute", Value::Int(31)),
            ("second", Value::Int(14)),
            ("millisecond", Value::Int(645)),
            ("microsecond", Value::Int(876)),
            ("nanosecond", Value::Int(123)),
        ])])
        .unwrap();
        // TemporalValue stores microsecond precision (6 digits), nanos are truncated
        assert!(result.to_string().starts_with("12:31:14.645876"));
    }

    #[test]
    fn test_datetime_from_map() {
        let result = eval_datetime(&[map_val(vec![
            ("year", Value::Int(1984)),
            ("month", Value::Int(10)),
            ("day", Value::Int(11)),
            ("hour", Value::Int(12)),
        ])])
        .unwrap();
        assert!(result.to_string().contains("1984-10-11T12:00"));
    }

    #[test]
    fn test_localdatetime_from_week() {
        // Week 1 of 1816 should be 1816-01-01 (Monday of that week)
        let result = eval_localdatetime(&[map_val(vec![
            ("year", Value::Int(1816)),
            ("week", Value::Int(1)),
        ])])
        .unwrap();
        assert_eq!(result.to_string(), "1816-01-01T00:00");

        // Week 52 of 1816
        let result = eval_localdatetime(&[map_val(vec![
            ("year", Value::Int(1816)),
            ("week", Value::Int(52)),
        ])])
        .unwrap();
        assert_eq!(result.to_string(), "1816-12-23T00:00");

        // Week 1 of 1817 (starts in 1816!)
        let result = eval_localdatetime(&[map_val(vec![
            ("year", Value::Int(1817)),
            ("week", Value::Int(1)),
        ])])
        .unwrap();
        assert_eq!(result.to_string(), "1816-12-30T00:00");
    }

    #[test]
    fn test_duration_from_map_extended() {
        let result = eval_duration(&[map_val(vec![
            ("years", Value::Int(1)),
            ("months", Value::Int(2)),
            ("days", Value::Int(3)),
        ])])
        .unwrap();
        // Duration is now returned as Value::Temporal(Duration{...})
        let dur_str = result.to_string();
        assert!(dur_str.starts_with('P'));
        assert!(dur_str.contains('Y')); // Should have years (14 months = 1 year + 2 months)
        assert!(dur_str.contains('D')); // Should have days
    }

    #[test]
    fn test_datetime_fromepoch() {
        let result = eval_datetime_fromepoch(&[Value::Int(0)]).unwrap();
        assert_eq!(result.to_string(), "1970-01-01T00:00Z");
    }

    #[test]
    fn test_datetime_fromepochmillis() {
        let result = eval_datetime_fromepochmillis(&[Value::Int(0)]).unwrap();
        assert_eq!(result.to_string(), "1970-01-01T00:00Z");
    }

    #[test]
    fn test_truncate_date_year() {
        let result = eval_truncate(
            "date",
            &[
                Value::String("year".to_string()),
                Value::String("1984-10-11".to_string()),
            ],
        )
        .unwrap();
        assert_eq!(result.to_string(), "1984-01-01");
    }

    #[test]
    fn test_truncate_date_month() {
        let result = eval_truncate(
            "date",
            &[
                Value::String("month".to_string()),
                Value::String("1984-10-11".to_string()),
            ],
        )
        .unwrap();
        assert_eq!(result.to_string(), "1984-10-01");
    }

    #[test]
    fn test_truncate_datetime_hour() {
        let result = eval_truncate(
            "datetime",
            &[
                Value::String("hour".to_string()),
                Value::String("1984-10-11T12:31:14Z".to_string()),
            ],
        )
        .unwrap();
        assert!(result.to_string().contains("1984-10-11T12:00"));
    }

    #[test]
    fn test_duration_between() {
        let result = eval_duration_between(&[
            Value::String("1984-10-11".to_string()),
            Value::String("1984-10-12".to_string()),
        ])
        .unwrap();
        assert_eq!(result.to_string(), "P1D");
    }

    #[test]
    fn test_duration_in_days() {
        let result = eval_duration_in_days(&[
            Value::String("1984-10-11".to_string()),
            Value::String("1984-10-21".to_string()),
        ])
        .unwrap();
        assert_eq!(result.to_string(), "P10D");
    }

    #[test]
    fn test_duration_in_months() {
        let result = eval_duration_in_months(&[
            Value::String("1984-10-11".to_string()),
            Value::String("1985-01-11".to_string()),
        ])
        .unwrap();
        assert_eq!(result.to_string(), "P3M");
    }

    #[test]
    fn test_duration_in_seconds() {
        let result = eval_duration_in_seconds(&[
            Value::String("1984-10-11T12:00:00".to_string()),
            Value::String("1984-10-11T13:00:00".to_string()),
        ])
        .unwrap();
        assert_eq!(result.to_string(), "PT1H");
    }

    #[test]
    fn test_classify_temporal() {
        assert_eq!(classify_temporal("1984-10-11"), Some(TemporalType::Date));
        assert_eq!(classify_temporal("12:31:14"), Some(TemporalType::LocalTime));
        assert_eq!(
            classify_temporal("12:31:14+01:00"),
            Some(TemporalType::Time)
        );
        assert_eq!(
            classify_temporal("1984-10-11T12:31:14"),
            Some(TemporalType::LocalDateTime)
        );
        assert_eq!(
            classify_temporal("1984-10-11T12:31:14Z"),
            Some(TemporalType::DateTime)
        );
        assert_eq!(
            classify_temporal("1984-10-11T12:31:14+01:00"),
            Some(TemporalType::DateTime)
        );
        assert_eq!(classify_temporal("P1Y2M3D"), Some(TemporalType::Duration));
    }

    #[test]
    fn test_add_months_to_date_clamping() {
        // Jan 31 + 1 month = Feb 28 (non-leap year)
        let date = NaiveDate::from_ymd_opt(2023, 1, 31).unwrap();
        let result = add_months(date, 1).unwrap();
        assert_eq!(result, NaiveDate::from_ymd_opt(2023, 2, 28).unwrap());

        // Jan 31 + 1 month in leap year = Feb 29
        let date = NaiveDate::from_ymd_opt(2024, 1, 31).unwrap();
        let result = add_months(date, 1).unwrap();
        assert_eq!(result, NaiveDate::from_ymd_opt(2024, 2, 29).unwrap());
    }

    #[test]
    fn test_cypher_duration_multiply() {
        let dur = CypherDuration::new(1, 1, 0);
        let result = dur.multiply(2.0).unwrap();
        assert_eq!(result.months, 2);
        assert_eq!(result.days, 2);
    }

    #[test]
    fn test_fractional_cascading_in_map() {
        // months: 5.5 cascades via avg Gregorian month (2629746s).
        // 0.5 months = 1314873s = 15 days + 18873s = 15d 5h 14m 33s
        let result = eval_duration(&[map_val(vec![
            ("months", Value::Float(5.5)),
            ("days", Value::Int(0)),
        ])])
        .unwrap();
        let s = result.to_string();
        assert_eq!(s, "P5M15DT5H14M33S");
    }

    #[test]
    fn test_fractional_cascading_full() {
        let result = eval_duration(&[map_val(vec![
            ("years", Value::Float(12.5)),
            ("months", Value::Float(5.5)),
            ("days", Value::Float(14.5)),
            ("hours", Value::Float(16.5)),
            ("minutes", Value::Float(12.5)),
            ("seconds", Value::Float(70.5)),
            ("nanoseconds", Value::Int(3)),
        ])])
        .unwrap();
        let s = result.to_string();
        // Verify roundtrip
        let dur = parse_duration(&s).unwrap();
        assert_eq!(dur.months, 155);
        assert_eq!(dur.days, 29);
    }

    #[test]
    fn test_parse_iso8601_duration_with_weeks() {
        let micros = parse_duration("P1W").unwrap().to_micros().unwrap();
        assert_eq!(micros, 7 * MICROS_PER_DAY);
    }

    #[test]
    fn test_parse_iso8601_duration_complex() {
        let micros = parse_duration("P1DT2H30M").unwrap().to_micros().unwrap();
        let expected = MICROS_PER_DAY + 2 * MICROS_PER_HOUR + 30 * MICROS_PER_MINUTE;
        assert_eq!(micros, expected);
    }
}
