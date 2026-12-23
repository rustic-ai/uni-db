// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Canonical datetime parsing shared across the workspace.
//!
//! This lives in `uni-common` rather than beside the other temporal helpers in
//! `uni-query-functions` because the storage layer needs it too, and
//! `uni-query-functions` depends on `uni-store` — putting it there would make
//! `uni-store` -> `uni-query-functions` a dependency cycle. It is pure chrono,
//! so the lowest crate is a natural home.

use anyhow::{Result, anyhow};
use chrono::{DateTime, FixedOffset, NaiveDateTime, TimeDelta, Utc};

/// Parse a datetime string to UTC.
///
/// Supports multiple formats:
/// - RFC3339 (e.g., "2023-01-01T00:00:00Z")
/// - "%Y-%m-%d %H:%M:%S %z" (e.g., "2023-01-01 00:00:00 +0000")
/// - "%Y-%m-%d %H:%M:%S" naive (assumed UTC)
///
/// This is the canonical datetime parsing function for temporal operations
/// like `validAt`. Using a single implementation ensures consistent behavior.
///
/// # Errors
///
/// Returns an error when the string matches none of the supported formats.
pub fn parse_datetime_utc(s: &str) -> Result<DateTime<Utc>> {
    // Temporal string renderings in the engine can include a bracketed timezone
    // suffix (e.g. "2020-01-01T00:00Z[UTC]"). Strip it for parsing while keeping
    // the explicit offset/UTC marker in the base datetime.
    let s = s.trim();
    let parse_input = match s.rfind('[') {
        Some(pos) if s.ends_with(']') => &s[..pos],
        _ => s,
    };

    DateTime::parse_from_rfc3339(parse_input)
        .map(|dt: DateTime<FixedOffset>| dt.with_timezone(&Utc))
        .or_else(|_| {
            // Handle formats without seconds (e.g., "2023-01-01T00:00Z")
            if let Some(base) = parse_input.strip_suffix('Z') {
                NaiveDateTime::parse_from_str(base, "%Y-%m-%dT%H:%M")
                    .map(|ndt| DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc))
            } else {
                // Handle formats without seconds with offset (e.g., "2023-01-01T00:00+05:00")
                DateTime::parse_from_str(parse_input, "%Y-%m-%dT%H:%M%:z")
                    .map(|dt: DateTime<FixedOffset>| dt.with_timezone(&Utc))
            }
        })
        .or_else(|_| {
            DateTime::parse_from_str(parse_input, "%Y-%m-%d %H:%M:%S %z")
                .map(|dt: DateTime<FixedOffset>| dt.with_timezone(&Utc))
        })
        .or_else(|_| {
            NaiveDateTime::parse_from_str(parse_input, "%Y-%m-%d %H:%M:%S")
                .map(|ndt| DateTime::<Utc>::from_naive_utc_and_offset(ndt, Utc))
        })
        .map_err(|_| anyhow!("Invalid datetime format: {}", s))
}

/// The earliest instant a `DATETIME` or `TIMESTAMP` property holds: 64-bit
/// nanoseconds since 1970.
pub const MIN_DATETIME: &str = "1677-09-21T00:12:43.145224192Z";

/// The latest instant a `DATETIME` or `TIMESTAMP` property holds.
pub const MAX_DATETIME: &str = "2262-04-11T23:47:16.854775807Z";

/// Whether `s` spells a date and time outside [`MIN_DATETIME`] to
/// [`MAX_DATETIME`].
///
/// A temporal constructor carries such a value as text, so this reads every
/// form one renders: with or without an offset (whose seconds may be given),
/// seconds, a fraction, a `[zone]` suffix, and a year of more than four digits.
/// Text that is no date and time is not out of range.
///
/// # Examples
///
/// ```
/// use uni_common::datetime::is_out_of_range;
///
/// assert!(is_out_of_range("1600-01-01T00:00Z"));
/// assert!(is_out_of_range("2300-01-01T00:00+01:00[Europe/Oslo]"));
/// assert!(!is_out_of_range("2000-01-01T00:00Z"));
/// assert!(!is_out_of_range("hello"));
/// ```
#[must_use]
pub fn is_out_of_range(s: &str) -> bool {
    parse_any_instant(s).is_some_and(|utc| utc.and_utc().timestamp_nanos_opt().is_none())
}

/// The instant `s` spells, in UTC; without an offset, `s` is taken as UTC.
fn parse_any_instant(s: &str) -> Option<NaiveDateTime> {
    let s = s.trim();
    let s = match s.rfind('[') {
        Some(at) if s.ends_with(']') => &s[..at],
        _ => s,
    };
    // Past the sign of a wide year and the dashes of the date.
    let time_at = s.find(['T', ' '])? + 1;
    let (base, offset) = match s[time_at..].find(['Z', '+', '-']) {
        Some(at) => s.split_at(time_at + at),
        None => (s, "Z"),
    };
    let offset = match offset {
        "Z" => TimeDelta::zero(),
        _ => {
            let mut seconds = 0;
            for (digits, unit) in offset[1..].split(':').zip([3_600, 60, 1]) {
                seconds += i64::from(digits.parse::<u8>().ok()?) * unit;
            }
            TimeDelta::seconds(if offset.starts_with('-') {
                -seconds
            } else {
                seconds
            })
        }
    };
    let base = base.trim_end().replacen(' ', "T", 1);
    let local = ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M"]
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(&base, format).ok())?;
    local.checked_sub_signed(offset)
}

/// Scales a duration by `factor`, as `duration * n` and `duration / n` do.
///
/// Months and days scale separately; the fraction of a month cascades into
/// days and seconds at the average Gregorian month (2 629 746 s), and the
/// fraction of a day into nanoseconds. Returns `(months, days, nanos)`.
///
/// # Examples
///
/// ```
/// use uni_common::datetime::scale_duration;
///
/// // Half of 1 month and 1 day: 15 days, 5 h 14 min 33 s of the month, 12 h.
/// assert_eq!(scale_duration(1, 1, 0, 0.5), (0, 15, 62_073_000_000_000));
/// ```
#[must_use]
pub fn scale_duration(months: i64, days: i64, nanos: i64, factor: f64) -> (i64, i64, i64) {
    const SECONDS_PER_DAY: f64 = 86_400.0;
    const NANOS_PER_SECOND: f64 = 1_000_000_000.0;
    const NANOS_PER_DAY: f64 = SECONDS_PER_DAY * NANOS_PER_SECOND;

    let months_f = months as f64 * factor;
    let whole_months = months_f.trunc() as i64;
    let frac_months = months_f.fract();

    // Cascade fractional months via average Gregorian month (2629746 seconds).
    let frac_month_seconds = frac_months * 2_629_746.0;
    let extra_days_from_months = (frac_month_seconds / SECONDS_PER_DAY).trunc();
    let remaining_secs_from_months = frac_month_seconds - extra_days_from_months * SECONDS_PER_DAY;

    let days_f = days as f64 * factor + extra_days_from_months;
    let whole_days = days_f.trunc() as i64;
    let frac_days = days_f.fract();

    let nanos_f = nanos as f64 * factor
        + remaining_secs_from_months * NANOS_PER_SECOND
        + frac_days * NANOS_PER_DAY;

    (whole_months, whole_days, nanos_f.trunc() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_range_ends_where_nanoseconds_do() {
        for (text, out) in [
            (MIN_DATETIME, false),
            (MAX_DATETIME, false),
            ("1677-09-21T00:12:43.145224191Z", true),
            ("2262-04-11T23:47:16.854775808Z", true),
            // The offset decides: the same wall clock, in and out.
            ("2262-04-12T00:47:16+01:00", false),
            ("2262-04-12T00:47:16", true),
            ("1677-09-21T00:12:44+01:00", true),
            ("1600-01-01T00:00", true),
            ("1600-01-01 00:00:00", true),
            ("1600-01-01T00:00:00.5+01:12:12[Europe/Stockholm]", true),
            ("+12000-01-01T00:00Z", true),
            ("-0001-01-01T00:00Z", true),
            ("2000-01-01T00:00-05:00", false),
            ("1600-01-01", false),
            ("T", false),
            ("a b+é", false),
            ("", false),
        ] {
            assert_eq!(is_out_of_range(text), out, "{text}");
        }
    }
}
