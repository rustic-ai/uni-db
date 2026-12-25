// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Dates past the calendar, up to 999 999 999 years either way.
//!
//! openCypher counts the time between such dates (`Temporal10`), which are
//! carried as text: neither a [`TemporalValue`](crate::TemporalValue) nor
//! `chrono` holds them.

// Rust guideline compliant

use chrono::{NaiveTime, Timelike};

use super::arith::{NANOS_PER_DAY, NANOS_PER_SECOND, nanos_of_day};
use super::parse::read_time;

/// The largest year either way.
///
/// It bounds every sum below: a span of two of these years is less than 2^41
/// days and less than 2^86 nanoseconds.
const MAX_YEAR: i64 = 999_999_999;

/// A date of the proleptic Gregorian calendar.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WideDate {
    year: i64,
    month: u32,
    day: u32,
}

/// A [`WideDate`] with a time of day.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WideDateTime {
    date: WideDate,
    time: NaiveTime,
}

impl WideDate {
    /// Reads `[+-]YYYY…-MM-DD`; `None` for no such date.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_common::datetime::WideDate;
    ///
    /// assert!(WideDate::parse("+999999999-12-31").is_some());
    /// assert!(WideDate::parse("+1000000000-01-01").is_none());
    /// ```
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        // Past the sign of the year.
        let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
        let (year_digits, rest) = digits.split_once('-')?;
        let (month, day) = rest.split_once('-')?;
        let number = |digits: &str| -> Option<i64> {
            let plain = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());
            plain.then(|| digits.parse().ok()).flatten()
        };
        if month.len() != 2 || day.len() != 2 {
            return None;
        }
        let year = number(year_digits).filter(|year| *year <= MAX_YEAR)?;
        let year = if text.starts_with('-') { -year } else { year };
        let month = u32::try_from(number(month)?).ok()?;
        let day = u32::try_from(number(day)?).ok()?;
        (day >= 1 && day <= days_in_month(year, month)?).then_some(Self { year, month, day })
    }

    /// The days from 1970-01-01.
    fn epoch_days(self) -> i64 {
        // Howard Hinnant's days-from-civil: years begin in March, so the
        // leap day is the last of one, and eras of 400 years are alike.
        let (month, day) = (i64::from(self.month), i64::from(self.day));
        let year = if month <= 2 { self.year - 1 } else { self.year };
        let era = year.div_euclid(400);
        let year_of_era = year.rem_euclid(400);
        let shifted_month = if month > 2 { month - 3 } else { month + 9 };
        let day_of_year = (153 * shifted_month + 2) / 5 + day - 1;
        let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
        era * 146_097 + day_of_era - 719_468
    }

    /// The whole months from here to `end`, and the days after them.
    #[must_use]
    pub fn months_and_days_to(self, end: Self) -> (i64, i64) {
        let count = |date: Self| date.year * 12 + i64::from(date.month) - 1;
        let mut months = count(end) - count(self);
        if months > 0 && end.day < self.day {
            months -= 1;
        } else if months < 0 && end.day > self.day {
            months += 1;
        }
        let there = count(self) + months;
        let (year, month) = (there.div_euclid(12), there.rem_euclid(12) + 1);
        // 1 to 12, for which there is a last day.
        let month = u32::try_from(month).unwrap_or(1);
        let day = days_in_month(year, month).map_or(self.day, |last| self.day.min(last));
        let after_months = Self { year, month, day };
        (months, end.epoch_days() - after_months.epoch_days())
    }
}

impl WideDateTime {
    /// Reads a [`WideDate`], or one with `T` and a time without an offset.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        Self::parse_with_time(text).or_else(|| {
            WideDate::parse(text).map(|date| Self {
                date,
                time: NaiveTime::MIN,
            })
        })
    }

    /// Reads a [`WideDate`] with `T` and a time without an offset.
    pub(super) fn parse_with_time(text: &str) -> Option<Self> {
        let (date, time) = text.split_once('T')?;
        Some(Self {
            date: WideDate::parse(date)?,
            time: read_time(time)?,
        })
    }

    /// The nanoseconds from 1970-01-01T00:00.
    #[must_use]
    pub fn nanos(self) -> i128 {
        debug_assert!(self.time.nanosecond() < 1_000_000_000);
        i128::from(self.date.epoch_days()) * i128::from(NANOS_PER_DAY)
            + i128::from(nanos_of_day(self.time))
    }
}

fn days_in_month(year: i64, month: u32) -> Option<u32> {
    let leap = year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0);
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Some(31),
        4 | 6 | 9 | 11 => Some(30),
        2 => Some(if leap { 29 } else { 28 }),
        _ => None,
    }
}

/// A time of any length in ISO 8601 form, like `PT17531639991215H59M59S`.
///
/// For a time past the 64 bits a duration has; the form is that of
/// [`TemporalValue`](crate::TemporalValue)'s `Display`.
///
/// # Examples
///
/// ```
/// use uni_common::datetime::render_wide_nanos;
///
/// assert_eq!(render_wide_nanos(-3_603_500_000_000), "PT-1H-3.5S");
/// assert_eq!(render_wide_nanos(0), "PT0S");
/// ```
#[must_use]
pub fn render_wide_nanos(nanos: i128) -> String {
    let sign = if nanos < 0 { "-" } else { "" };
    let per_second = u128::from(NANOS_PER_SECOND.unsigned_abs());
    let nanos = nanos.unsigned_abs();
    let (seconds, rest) = (nanos / per_second, nanos % per_second);
    let (hours, minutes, seconds) = (seconds / 3_600, seconds / 60 % 60, seconds % 60);
    let mut out = String::from("PT");
    if hours != 0 {
        out.push_str(&format!("{sign}{hours}H"));
    }
    if minutes != 0 {
        out.push_str(&format!("{sign}{minutes}M"));
    }
    if rest != 0 {
        let places = format!("{rest:09}");
        out.push_str(&format!(
            "{sign}{seconds}.{}S",
            places.trim_end_matches('0')
        ));
    } else if seconds != 0 || out == "PT" {
        out.push_str(&format!("{sign}{seconds}S"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::TemporalValue;

    #[test]
    fn wide_days_agree_with_the_calendar() {
        for text in [
            "1970-01-01",
            "2020-02-29",
            "1600-12-31",
            "-0001-03-01",
            "+12000-02-28",
        ] {
            let wide = WideDate::parse(text).unwrap();
            let date = chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").unwrap();
            assert_eq!(wide.epoch_days(), i64::from(date.to_epoch_days()), "{text}");
        }
        for text in [
            "2019-02-29",
            "2019-2-01",
            "2019-13-01",
            "2019-01-00",
            "+-2019-01-01",
            "9223372036854775807-01-01",
            "2019-01-01x",
            "",
        ] {
            assert_eq!(WideDate::parse(text), None, "{text:?}");
        }
    }

    #[test]
    fn the_longest_spans_are_counted() {
        let (first, last) = ("-999999999-01-01", "+999999999-12-31");
        let (start, end) = (
            WideDate::parse(first).unwrap(),
            WideDate::parse(last).unwrap(),
        );
        assert_eq!(start.months_and_days_to(end), (23_999_999_987, 30));
        assert_eq!(end.months_and_days_to(start), (-23_999_999_987, -30));
    }

    #[test]
    fn a_wide_time_renders_as_a_duration_does() {
        for nanos in [
            0,
            1,
            -1,
            500_000_000,
            -3_500_000_000,
            -3_723_500_000_000,
            86_400_000_000_000,
        ] {
            let value = TemporalValue::Duration {
                months: 0,
                days: 0,
                nanos,
            };
            assert_eq!(
                render_wide_nanos(nanos.into()),
                value.to_string(),
                "{nanos}"
            );
        }
    }
}
