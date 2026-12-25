// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Checked arithmetic on dates, times and durations.
//!
//! The one place that adds to a date, converts between units of time, narrows
//! a component a query gave, or scales a duration. A result its type cannot
//! hold is a [`TemporalRangeError`]: nothing here wraps, clamps, saturates,
//! substitutes a default or panics. The lints below keep it so.

// Rust guideline compliant

// Not in tests: one that overflows fails, which is what a test is for.
#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        clippy::cast_sign_loss
    )
)]

use std::fmt;

use chrono::{Datelike, Months, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta, Timelike};

use super::decimal::{Decimal, Ratio};
use crate::api::error::UniError;
use crate::value::{TemporalValue, Value};

/// Seconds in a day without a change of offset.
pub(super) const SECONDS_PER_DAY: i64 = 86_400;
/// Nanoseconds in a second.
pub(super) const NANOS_PER_SECOND: i64 = 1_000_000_000;
/// Nanoseconds in a day without a change of offset.
pub(super) const NANOS_PER_DAY: i64 = 86_400_000_000_000;
/// [`NANOS_PER_DAY`] for sums that may pass 64 bits on the way.
const NANOS_PER_DAY_WIDE: i128 = 86_400_000_000_000;
/// Nanoseconds in the average Gregorian month, 2 629 746 seconds: what the
/// fraction of a month is worth.
pub(super) const NANOS_PER_MONTH: i64 = 2_629_746_000_000_000;

/// A date, time or duration past the range of its type.
///
/// # Examples
///
/// ```
/// use uni_common::datetime::{CypherDuration, TemporalRangeError};
///
/// let most = CypherDuration::new(i64::MAX, 0, 0);
/// let error: TemporalRangeError = most.add(&CypherDuration::new(1, 0, 0)).unwrap_err();
/// assert_eq!(error.to_string(), "ArgumentError: duration out of range");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemporalRangeError {
    what: String,
}

impl TemporalRangeError {
    /// An error saying that `what` is out of range.
    #[must_use]
    pub fn new(what: impl Into<String>) -> Self {
        Self { what: what.into() }
    }

    /// The error of a duration one of whose parts does not fit.
    pub(super) fn duration() -> Self {
        Self::new("duration")
    }

    /// The error of a date no calendar here reaches.
    pub(super) fn date() -> Self {
        Self::new("date arithmetic")
    }
}

impl fmt::Display for TemporalRangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ArgumentError: {} out of range", self.what)
    }
}

impl std::error::Error for TemporalRangeError {}

impl From<TemporalRangeError> for UniError {
    fn from(error: TemporalRangeError) -> Self {
        Self::InvalidArgument {
            arg: "temporal".to_owned(),
            message: format!("{} out of range", error.what),
        }
    }
}

type Result<T> = std::result::Result<T, TemporalRangeError>;

/// The days from 1970-01-01 to `date`, as a `DATE` holds them.
///
/// # Examples
///
/// ```
/// use chrono::NaiveDate;
/// use uni_common::datetime::epoch_days;
///
/// assert_eq!(epoch_days(NaiveDate::from_ymd_opt(1970, 1, 2).unwrap()), 1);
/// ```
#[must_use]
pub fn epoch_days(date: NaiveDate) -> i32 {
    date.to_epoch_days()
}

/// The date `days` after 1970-01-01.
///
/// # Errors
///
/// Fails if there is no such date.
pub fn date_of_epoch_days(days: i64) -> Result<NaiveDate> {
    i32::try_from(days)
        .ok()
        .and_then(NaiveDate::from_epoch_days)
        .ok_or_else(TemporalRangeError::date)
}

/// The nanoseconds from midnight to `time`.
///
/// # Examples
///
/// ```
/// use chrono::NaiveTime;
/// use uni_common::datetime::nanos_of_day;
///
/// let time = NaiveTime::from_hms_nano_opt(0, 0, 1, 5).unwrap();
/// assert_eq!(nanos_of_day(time), 1_000_000_005);
/// ```
#[must_use]
pub fn nanos_of_day(time: NaiveTime) -> i64 {
    // At most 86 400 seconds and two more of a leap second: far from the ends
    // of 64 bits, so the saturating forms never saturate.
    i64::from(time.num_seconds_from_midnight())
        .saturating_mul(NANOS_PER_SECOND)
        .saturating_add(i64::from(time.nanosecond()))
}

/// The time of day `nanos` after midnight.
///
/// # Errors
///
/// Fails if `nanos` is negative or a day or more.
pub fn time_of_day(nanos: i64) -> Result<NaiveTime> {
    let seconds = u32::try_from(nanos.div_euclid(NANOS_PER_SECOND)).ok();
    let rest = u32::try_from(nanos.rem_euclid(NANOS_PER_SECOND)).ok();
    seconds
        .zip(rest)
        .and_then(|(s, n)| NaiveTime::from_num_seconds_from_midnight_opt(s, n))
        .ok_or_else(|| TemporalRangeError::new("time of day"))
}

/// The nanoseconds from 1970-01-01T00:00 to `at`, as a date and time holds
/// them.
///
/// # Errors
///
/// Fails outside [`MIN_DATETIME`](super::MIN_DATETIME) to
/// [`MAX_DATETIME`](super::MAX_DATETIME).
///
/// # Examples
///
/// ```
/// use chrono::NaiveDate;
/// use uni_common::datetime::nanos_from_civil;
///
/// let day = |year| NaiveDate::from_ymd_opt(year, 1, 1).unwrap().and_hms_opt(0, 0, 1).unwrap();
/// assert_eq!(nanos_from_civil(day(1970)), Ok(1_000_000_000));
/// assert!(nanos_from_civil(day(1600)).is_err());
/// ```
pub fn nanos_from_civil(at: NaiveDateTime) -> Result<i64> {
    at.and_utc().timestamp_nanos_opt().ok_or_else(|| {
        TemporalRangeError::new(format!(
            "date and time {} (it holds {} to {})",
            super::render_local(at),
            super::MIN_DATETIME,
            super::MAX_DATETIME
        ))
    })
}

/// The nanoseconds from 1970-01-01T00:00 to `at`, for every date there is.
#[must_use]
pub(super) fn wide_nanos(at: NaiveDateTime) -> i128 {
    let utc = at.and_utc();
    // A quarter of a million years are less than 2^74 nanoseconds.
    i128::from(utc.timestamp())
        .saturating_mul(i128::from(NANOS_PER_SECOND))
        .saturating_add(i128::from(utc.timestamp_subsec_nanos()))
}

/// The nanoseconds from `start` to `end`.
///
/// # Errors
///
/// Fails if 64 bits cannot hold them (some 292 years).
pub fn nanos_between(start: NaiveDateTime, end: NaiveDateTime) -> Result<i64> {
    end.signed_duration_since(start)
        .num_nanoseconds()
        .ok_or_else(TemporalRangeError::duration)
}

/// `date` moved by `days`.
///
/// # Errors
///
/// Fails if there is no such date.
pub fn add_days(date: NaiveDate, days: i64) -> Result<NaiveDate> {
    TimeDelta::try_days(days)
        .and_then(|delta| date.checked_add_signed(delta))
        .ok_or_else(TemporalRangeError::date)
}

/// `at` moved by `seconds`.
///
/// # Errors
///
/// Fails if there is no such date.
pub fn add_seconds(at: NaiveDateTime, seconds: i64) -> Result<NaiveDateTime> {
    TimeDelta::try_seconds(seconds)
        .and_then(|delta| at.checked_add_signed(delta))
        .ok_or_else(TemporalRangeError::date)
}

/// `date` moved by `months`, to the last day of a month that is too short.
///
/// # Errors
///
/// Fails if there is no such date.
///
/// # Examples
///
/// ```
/// use chrono::NaiveDate;
/// use uni_common::datetime::add_months;
///
/// let date = |m, d| NaiveDate::from_ymd_opt(2023, m, d).unwrap();
/// assert_eq!(add_months(date(1, 31), 1), Ok(date(2, 28)));
/// assert!(add_months(date(1, 31), i64::MAX).is_err());
/// ```
pub fn add_months(date: NaiveDate, months: i64) -> Result<NaiveDate> {
    u32::try_from(months.unsigned_abs())
        .ok()
        .map(Months::new)
        .and_then(|count| {
            if months < 0 {
                date.checked_sub_months(count)
            } else {
                date.checked_add_months(count)
            }
        })
        .ok_or_else(TemporalRangeError::date)
}

/// The whole months from `start` to `end`, negative if `end` is earlier.
#[must_use]
pub fn months_between(start: NaiveDate, end: NaiveDate) -> i64 {
    let count = |date: NaiveDate| {
        // Years are within 2^18 of zero.
        i64::from(date.year())
            .saturating_mul(12)
            .saturating_add(i64::from(date.month0()))
    };
    let months = count(end).saturating_sub(count(start));
    // The last month is not a whole one if the day has not come around.
    if months > 0 && end.day() < start.day() {
        months.saturating_sub(1)
    } else if months < 0 && end.day() > start.day() {
        months.saturating_add(1)
    } else {
        months
    }
}

/// `at` moved by a duration: its months, then its days, then its time.
///
/// # Errors
///
/// Fails if a step leads to no date.
pub(super) fn shift(at: NaiveDateTime, by: &CypherDuration) -> Result<NaiveDateTime> {
    let date = add_days(add_months(at.date(), by.months)?, by.days)?;
    date.and_time(at.time())
        .checked_add_signed(TimeDelta::nanoseconds(by.nanos))
        .ok_or_else(TemporalRangeError::date)
}

/// `date` moved by a duration, whose time counts for its whole days only.
///
/// # Errors
///
/// Fails if a step leads to no date.
pub(super) fn shift_date(date: NaiveDate, by: &CypherDuration) -> Result<NaiveDate> {
    let date = add_days(add_months(date, by.months)?, by.days)?;
    // Towards zero: less than a day back is no day back.
    add_days(date, by.nanos / NANOS_PER_DAY)
}

/// Nanoseconds since midnight moved by `nanos`, around the clock.
#[must_use]
pub(super) fn shift_time(nanos_since_midnight: i64, nanos: i64) -> i64 {
    // Each term is within a day of zero.
    nanos_since_midnight
        .rem_euclid(NANOS_PER_DAY)
        .saturating_add(nanos.rem_euclid(NANOS_PER_DAY))
        .rem_euclid(NANOS_PER_DAY)
}

/// The time of day in another offset, as nanoseconds since midnight.
#[must_use]
pub fn reoffset_time(nanos_since_midnight: i64, from_seconds: i32, to_seconds: i32) -> i64 {
    // 32 bits of seconds are less than 2^62 nanoseconds.
    let moved = i64::from(to_seconds)
        .saturating_sub(i64::from(from_seconds))
        .rem_euclid(SECONDS_PER_DAY)
        .saturating_mul(NANOS_PER_SECOND);
    shift_time(nanos_since_midnight, moved)
}

/// The fraction of a second three components name together, in nanoseconds.
///
/// Each is a count of its own unit up to a second: `millisecond: 645,
/// microsecond: 876` is .645876, and so is `microsecond: 645876`.
///
/// # Errors
///
/// Fails if one is negative or they make a second or more.
pub fn subsecond_nanos(millis: i64, micros: i64, nanos: i64) -> Result<u32> {
    let sum = || {
        if millis < 0 || micros < 0 || nanos < 0 {
            return None;
        }
        let sum = millis
            .checked_mul(1_000_000)?
            .checked_add(micros.checked_mul(1_000)?)?
            .checked_add(nanos)?;
        (sum < NANOS_PER_SECOND).then_some(sum)
    };
    sum()
        .and_then(|sum| u32::try_from(sum).ok())
        .ok_or_else(|| TemporalRangeError::new("fraction of a second"))
}

/// A duration in months, days and nanoseconds.
///
/// The three do not convert into one another: a month has 28 to 31 days and a
/// day 23 to 25 hours.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CypherDuration {
    /// Months, 12 to a year.
    pub months: i64,
    /// Days, 7 to a week.
    pub days: i64,
    /// Nanoseconds: the hours, minutes and seconds.
    pub nanos: i64,
}

impl CypherDuration {
    /// A duration of `months`, `days` and `nanos`.
    #[must_use]
    pub fn new(months: i64, days: i64, nanos: i64) -> Self {
        Self {
            months,
            days,
            nanos,
        }
    }

    /// The duration as a value.
    #[must_use]
    pub fn to_temporal_value(&self) -> Value {
        Value::Temporal(TemporalValue::Duration {
            months: self.months,
            days: self.days,
            nanos: self.nanos,
        })
    }

    /// A duration of `micros` microseconds, whole days of 24 hours first.
    #[must_use]
    pub fn from_micros(micros: i64) -> Self {
        const MICROS_PER_DAY: i64 = NANOS_PER_DAY / 1_000;
        Self {
            months: 0,
            days: micros / MICROS_PER_DAY,
            // Less than a day of them.
            nanos: (micros % MICROS_PER_DAY).saturating_mul(1_000),
        }
    }

    /// The duration in ISO 8601 form, like `P1Y2M3DT4H5M6.7S`.
    ///
    /// The form `toString` gives: that of [`TemporalValue`]'s `Display`.
    #[must_use]
    pub fn to_iso8601(&self) -> String {
        self.to_temporal_value().to_string()
    }

    /// The sum, part by part.
    ///
    /// # Errors
    ///
    /// Fails if a part overflows.
    pub fn add(&self, other: &Self) -> Result<Self> {
        self.zip(other, i64::checked_add)
    }

    /// The difference, part by part.
    ///
    /// # Errors
    ///
    /// Fails if a part overflows.
    pub fn sub(&self, other: &Self) -> Result<Self> {
        self.zip(other, i64::checked_sub)
    }

    fn zip(&self, other: &Self, op: fn(i64, i64) -> Option<i64>) -> Result<Self> {
        let part = |a, b| op(a, b).ok_or_else(TemporalRangeError::duration);
        Ok(Self {
            months: part(self.months, other.months)?,
            days: part(self.days, other.days)?,
            nanos: part(self.nanos, other.nanos)?,
        })
    }

    /// The duration backwards.
    ///
    /// # Errors
    ///
    /// Fails if a part is `i64::MIN`, which has no negation.
    pub fn negate(&self) -> Result<Self> {
        Self::default().sub(self)
    }

    /// The duration `factor` times.
    ///
    /// Months and days scale separately. What is left of a month becomes days
    /// and time at the average Gregorian month (2 629 746 s), what is left of
    /// a day time, and what is left of a nanosecond is dropped. The arithmetic
    /// is exact: a float counts for the shortest decimal that names it.
    ///
    /// # Errors
    ///
    /// Fails if `factor` is not finite or a part overflows.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_common::datetime::CypherDuration;
    ///
    /// // Half of a month and a day: 15 days, 5 h 14 min 33 s, and 12 h.
    /// assert_eq!(
    ///     CypherDuration::new(1, 1, 0).multiply(0.5),
    ///     Ok(CypherDuration::new(0, 15, 62_073_000_000_000))
    /// );
    /// assert!(CypherDuration::new(1, 0, 0).multiply(f64::NAN).is_err());
    /// ```
    pub fn multiply(&self, factor: f64) -> Result<Self> {
        let factor = Decimal::from_f64(factor).ok_or_else(TemporalRangeError::duration)?;
        self.scale(&Ratio::of(factor))
    }

    /// The duration divided by `divisor`, scaled as by [`Self::multiply`].
    ///
    /// # Errors
    ///
    /// Fails if `divisor` is zero or not finite, or a part overflows.
    pub fn divide(&self, divisor: f64) -> Result<Self> {
        let ratio = Decimal::from_f64(divisor)
            .and_then(|divisor| Ratio::one_over(divisor))
            .ok_or_else(|| TemporalRangeError::new(format!("a duration divided by {divisor}")))?;
        self.scale(&ratio)
    }

    /// The duration divided by a count of values, as an average is.
    ///
    /// # Errors
    ///
    /// Fails for a `count` of 0 only: a mean is no larger than the sum.
    pub fn mean_of(&self, count: u64) -> Result<Self> {
        let ratio = Ratio::one_in(count)
            .ok_or_else(|| TemporalRangeError::new("the mean of no durations"))?;
        self.scale(&ratio)
    }

    fn scale(&self, by: &Ratio) -> Result<Self> {
        self.scale_parts(by)
            .ok_or_else(TemporalRangeError::duration)
    }

    fn scale_parts(&self, by: &Ratio) -> Option<Self> {
        let (num, den) = (by.numerator(), by.denominator());
        let per_day = NANOS_PER_DAY_WIDE;
        let times = |part: i64| i128::from(part).checked_mul(num);

        let months = times(self.months)?;
        let days = times(self.days)?;
        // Counted in the `den`th part of a nanosecond, so that nothing is lost
        // before the last step.
        let of_month = months
            .checked_rem(den)?
            .checked_mul(i128::from(NANOS_PER_MONTH))?;
        let day = den.checked_mul(per_day)?;
        let of_day = days.checked_rem(den)?.checked_mul(per_day)?;
        let nanos = times(self.nanos)?
            .checked_add(of_month.checked_rem(day)?)?
            .checked_add(of_day)?;
        let days = days
            .checked_div(den)?
            .checked_add(of_month.checked_div(day)?)?;
        Some(Self {
            months: i64::try_from(months.checked_div(den)?).ok()?,
            days: i64::try_from(days).ok()?,
            nanos: i64::try_from(nanos.checked_div(den)?).ok()?,
        })
    }

    /// The duration in microseconds, a month counted as 30 days.
    ///
    /// Only for an estimate: a duration with months has no length.
    ///
    /// # Errors
    ///
    /// Fails if the total does not fit 64 bits.
    pub fn to_micros(&self) -> Result<i64> {
        let total = || {
            i128::from(self.months)
                .checked_mul(30)?
                .checked_add(i128::from(self.days))?
                .checked_mul(i128::from(NANOS_PER_DAY / 1_000))?
                .checked_add(i128::from(self.nanos / 1_000))
        };
        total()
            .and_then(|micros| i64::try_from(micros).ok())
            .ok_or_else(TemporalRangeError::duration)
    }

    /// The parts as an interval column holds them.
    ///
    /// # Errors
    ///
    /// Fails if the months or the days do not fit its 32 bits.
    pub fn to_interval_parts(&self) -> Result<(i32, i32, i64)> {
        let narrow = |n: i64| i32::try_from(n).map_err(|_| TemporalRangeError::duration());
        Ok((narrow(self.months)?, narrow(self.days)?, self.nanos))
    }
}

/// The parts of a duration as they are read, before what is left of a month
/// or a day moves on.
#[derive(Debug, Default)]
pub struct DurationParts {
    months: Decimal,
    days: Decimal,
    nanos: i128,
}

/// The parts a duration is written in.
///
/// One of these scaled by a [`Decimal`] is what `P1.5Y` or `{years: 1.5}` says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurationUnit {
    /// So many months.
    Months(i64),
    /// So many days.
    Days(i64),
    /// So many nanoseconds.
    Nanos(i64),
}

impl DurationParts {
    /// Adds `count` of `unit`.
    ///
    /// # Errors
    ///
    /// Fails if the total does not fit.
    pub fn add(&mut self, count: Decimal, unit: DurationUnit) -> Result<()> {
        let done = match unit {
            DurationUnit::Months(n) => count
                .checked_mul(n)
                .and_then(|months| self.months.checked_add(months))
                .map(|months| self.months = months),
            DurationUnit::Days(n) => count
                .checked_mul(n)
                .and_then(|days| self.days.checked_add(days))
                .map(|days| self.days = days),
            DurationUnit::Nanos(n) => count
                .whole_of(n)
                .and_then(|nanos| self.nanos.checked_add(nanos))
                .map(|nanos| self.nanos = nanos),
        };
        done.ok_or_else(TemporalRangeError::duration)
    }

    /// The duration they make, as a query constructs one.
    ///
    /// Columns hold months and days in 32 bits each, far past the range of a
    /// date. A larger count would come back from one as another number, so
    /// there is no such duration.
    ///
    /// # Errors
    ///
    /// Fails if a part does not fit.
    pub fn finish(&self) -> Result<CypherDuration> {
        let make = || {
            let of_month = self.months.fraction().whole_of(NANOS_PER_MONTH)?;
            let days = self.days.checked_add(Decimal::from(
                i64::try_from(of_month / NANOS_PER_DAY_WIDE).ok()?,
            ))?;
            let nanos = self
                .nanos
                .checked_add(of_month % NANOS_PER_DAY_WIDE)?
                .checked_add(days.fraction().whole_of(NANOS_PER_DAY)?)?;
            Some(CypherDuration::new(
                self.months.trunc()?,
                days.trunc()?,
                i64::try_from(nanos).ok()?,
            ))
        };
        let duration = make().ok_or_else(TemporalRangeError::duration)?;
        duration.to_interval_parts()?;
        Ok(duration)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn date(y: i32, m: u32, d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(y, m, d).unwrap()
    }

    #[test]
    fn days_and_months_past_the_calendar_are_errors() {
        let day = date(2020, 1, 31);
        for days in [i64::MIN, -200_000_000, 200_000_000, i64::MAX] {
            assert!(add_days(day, days).is_err(), "{days} days");
        }
        for months in [i64::MIN, -12 * 300_000, 12 * 300_000, 12 << 32, i64::MAX] {
            assert!(add_months(day, months).is_err(), "{months} months");
        }
        for seconds in [i64::MIN, i64::MAX] {
            let noon = day.and_hms_opt(12, 0, 0).unwrap();
            assert!(add_seconds(noon, seconds).is_err(), "{seconds} s");
        }
        assert_eq!(add_months(day, 1), Ok(date(2020, 2, 29)));
        assert_eq!(add_months(day, -2), Ok(date(2019, 11, 30)));
        assert_eq!(add_months(day, 0), Ok(day));
        assert!(date_of_epoch_days(i64::from(i32::MAX) + 1).is_err());
        assert!(date_of_epoch_days(i64::from(i32::MIN)).is_err());
        assert_eq!(date_of_epoch_days(-1), Ok(date(1969, 12, 31)));
    }

    #[test]
    fn every_time_of_day_and_nothing_else_is_one() {
        for nanos in [0, 1, NANOS_PER_SECOND, NANOS_PER_DAY - 1] {
            assert_eq!(nanos_of_day(time_of_day(nanos).unwrap()), nanos);
        }
        for nanos in [i64::MIN, -1, NANOS_PER_DAY, i64::MAX] {
            assert!(time_of_day(nanos).is_err(), "{nanos}");
        }
    }

    #[test]
    fn a_time_goes_around_the_clock_however_far() {
        for (start, by, want) in [
            (0, -1, NANOS_PER_DAY - 1),
            (NANOS_PER_DAY - 1, 1, 0),
            (5, i64::MAX, (5 + i64::MAX % NANOS_PER_DAY) % NANOS_PER_DAY),
            (
                5,
                i64::MIN,
                (5 + i64::MIN.rem_euclid(NANOS_PER_DAY)) % NANOS_PER_DAY,
            ),
        ] {
            assert_eq!(shift_time(start, by), want, "{start} + {by}");
        }
        // 00:30 at +01:00 is 23:30 at UTC.
        let half_past = 1_800 * NANOS_PER_SECOND;
        assert_eq!(
            reoffset_time(half_past, 3_600, 0),
            NANOS_PER_DAY - half_past
        );
    }

    #[test]
    fn a_fraction_of_a_second_is_less_than_one() {
        assert_eq!(subsecond_nanos(645, 876, 123), Ok(645_876_123));
        assert_eq!(subsecond_nanos(0, 645_876, 0), Ok(645_876_000));
        for (millis, micros, nanos) in [
            (1_000, 0, 0),
            (999, 1_000, 0),
            (-1, 0, 0),
            (0, 0, -1),
            // Wrapped in 32 bits these were in range.
            (4_295, 0, 0),
            (1 << 32, 0, 0),
            (i64::MAX, i64::MAX, i64::MAX),
        ] {
            assert!(
                subsecond_nanos(millis, micros, nanos).is_err(),
                "{millis} {micros} {nanos}"
            );
        }
    }

    #[test]
    fn a_duration_past_its_range_is_an_error() {
        let most = CypherDuration::new(i64::MAX, i64::MAX, i64::MAX);
        let least = CypherDuration::new(i64::MIN, i64::MIN, i64::MIN);
        let one = CypherDuration::new(1, 1, 1);
        assert!(most.add(&one).is_err());
        assert!(least.sub(&one).is_err());
        assert!(least.negate().is_err());
        assert_eq!(one.negate(), Ok(CypherDuration::new(-1, -1, -1)));
        for factor in [2.0, -2.0, 1e30, f64::MAX, f64::INFINITY, f64::NAN] {
            assert!(most.multiply(factor).is_err(), "times {factor}");
        }
        for divisor in [0.0, -0.0, 0.5, 1e-30, f64::INFINITY, f64::NAN] {
            assert!(most.divide(divisor).is_err(), "over {divisor}");
        }
        assert_eq!(most.multiply(1.0), Ok(most));
        assert_eq!(most.mean_of(1), Ok(most));
        assert!(most.mean_of(u64::MAX).is_ok());
        assert!(least.mean_of(2).is_ok());
    }

    #[test]
    fn scaling_is_exact() {
        let nanos = |n| CypherDuration::new(0, 0, n);
        // The third as a float times these lost the last nanosecond.
        assert_eq!(
            nanos(90_000_000_000_003).divide(3.0),
            Ok(nanos(30_000_000_000_001))
        );
        assert_eq!(
            nanos(1_000_000_000).multiply(1.001),
            Ok(nanos(1_001_000_000))
        );
        // Above 2^53 a float has no odd numbers.
        assert_eq!(nanos((1 << 53) + 1).multiply(1.0), Ok(nanos((1 << 53) + 1)));
        assert_eq!(nanos(7).mean_of(2), Ok(nanos(3)));
        assert_eq!(nanos(-7).mean_of(2), Ok(nanos(-3)));
        assert_eq!(
            CypherDuration::new(3, 3, 0).mean_of(2),
            Ok(CypherDuration::new(1, 16, 62_073_000_000_000))
        );
        assert!(nanos(7).mean_of(0).is_err());
    }

    #[test]
    fn microseconds_come_back() {
        for micros in [i64::MIN, -86_400_000_001, -1, 0, 86_400_000_001, i64::MAX] {
            assert_eq!(CypherDuration::from_micros(micros).to_micros(), Ok(micros));
        }
        assert!(CypherDuration::new(i64::MAX, 0, 0).to_micros().is_err());
    }
}
