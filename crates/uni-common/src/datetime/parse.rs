// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Reads dates, times and durations from text.
//!
//! One reader for every entrance: the Cypher constructors, text written to a
//! declared property, a bulk load, `COPY`, `validAt` and `AS OF`. Each had its
//! own list of forms, so a text one took another refused or stored as NULL.

// Rust guideline compliant

use anyhow::{Result, anyhow};
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Timelike, Utc, Weekday};

use super::arith::{
    CypherDuration, DurationParts, DurationUnit, NANOS_PER_SECOND, date_of_epoch_days, time_of_day,
    wide_nanos,
};
use super::decimal::Decimal;
use super::wide::WideDateTime;
use super::zone::{TimezoneInfo, parse_offset, parse_timezone};
use crate::value::{TemporalType, TemporalValue, local_datetime};

/// Nanoseconds in an hour.
const NANOS_PER_HOUR: i64 = 3_600 * NANOS_PER_SECOND;
/// Nanoseconds in a minute.
const NANOS_PER_MINUTE: i64 = 60 * NANOS_PER_SECOND;

/// A date, a time and a zone, as a text or a value gives them.
///
/// A part it leaves out is `None`, never a default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TemporalParts {
    /// The date.
    pub date: Option<NaiveDate>,
    /// The time of day.
    pub time: Option<NaiveTime>,
    /// The offset or the zone.
    pub zone: Option<TimezoneInfo>,
}

impl TemporalParts {
    /// Reads a date, a time, or both, each with or without a zone.
    ///
    /// Dates are read in the calendar, week and ordinal forms of ISO 8601,
    /// times to the nanosecond, both with and without separators; `T` or a
    /// space stands between them. A zone is an offset, a `[name]`, or both.
    /// Four digits alone are a year: see [`Self::parse_time`].
    ///
    /// # Errors
    ///
    /// Fails if `text` has none of these forms, names a day, time or zone
    /// there is not, or gives an offset its zone does not have then.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_common::datetime::TemporalParts;
    ///
    /// let both = TemporalParts::parse("2015-W30-2T214032.142Z")?;
    /// assert_eq!(both.date.unwrap().to_string(), "2015-07-21");
    /// assert_eq!(TemporalParts::parse("21:40")?.date, None);
    /// assert!(TemporalParts::parse("2015-07-21T25:00").is_err());
    /// # Ok::<(), anyhow::Error>(())
    /// ```
    pub fn parse(text: &str) -> Result<Self> {
        Self::read(text, false)?.checked()
    }

    /// Reads as [`Self::parse`] does, but takes four digits for a time.
    ///
    /// # Errors
    ///
    /// As [`Self::parse`].
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_common::datetime::TemporalParts;
    ///
    /// // 21:40, two hours behind UTC; or February of the year 2140.
    /// assert!(TemporalParts::parse_time("2140-02")?.date.is_none());
    /// assert!(TemporalParts::parse("2140-02")?.time.is_none());
    /// # Ok::<(), anyhow::Error>(())
    /// ```
    pub fn parse_time(text: &str) -> Result<Self> {
        Self::read(text, true)?.checked()
    }

    /// The parts of a value; `None` for a duration or an interval.
    ///
    /// # Errors
    ///
    /// Fails if the value holds no time of day, or names a zone there is not.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_common::TemporalValue;
    /// use uni_common::datetime::TemporalParts;
    ///
    /// let day = TemporalValue::Date { days_since_epoch: 1 };
    /// let parts = TemporalParts::of(&day)?.unwrap();
    /// assert_eq!(parts, TemporalParts::parse("1970-01-02")?);
    /// # Ok::<(), anyhow::Error>(())
    /// ```
    pub fn of(value: &TemporalValue) -> Result<Option<Self>> {
        let zone = TimezoneInfo::of(value)?;
        let (date, time) = match value {
            TemporalValue::Date { days_since_epoch } => {
                (Some(date_of_epoch_days((*days_since_epoch).into())?), None)
            }
            TemporalValue::LocalTime {
                nanos_since_midnight,
            }
            | TemporalValue::Time {
                nanos_since_midnight,
                ..
            } => (None, Some(time_of_day(*nanos_since_midnight)?)),
            TemporalValue::LocalDateTime { nanos_since_epoch } => {
                let local = local_datetime(*nanos_since_epoch, 0);
                (Some(local.date()), Some(local.time()))
            }
            TemporalValue::DateTime {
                nanos_since_epoch,
                offset_seconds,
                ..
            } => {
                let local = local_datetime(*nanos_since_epoch, *offset_seconds);
                (Some(local.date()), Some(local.time()))
            }
            TemporalValue::Duration { .. } | TemporalValue::Btic { .. } => return Ok(None),
        };
        Ok(Some(Self { date, time, zone }))
    }

    fn read(text: &str, time_first: bool) -> Result<Self> {
        let unreadable = || anyhow!("Invalid date or time format: '{text}'");
        let (base, name) = split_zone_name(text.trim())?;

        let parts = split_date_and_time(base);
        let (date, time, offset) = if let Some((date, rest)) = parts {
            let (time, offset) = read_clock(rest)?.ok_or_else(unreadable)?;
            (Some(date), Some(time), offset)
        } else if let Some((time, offset)) = time_first
            .then(|| read_clock(base))
            .and_then(Result::ok)
            .flatten()
        {
            (None, Some(time), offset)
        } else if let Some(date) = read_date(base) {
            (Some(date), None, None)
        } else {
            let (time, offset) = read_clock(base)?.ok_or_else(unreadable)?;
            (None, Some(time), offset)
        };

        let zone = match name {
            Some(name) => Some(match parse_timezone(name)? {
                TimezoneInfo::Named { zone, .. } => TimezoneInfo::Named { zone, offset },
                fixed => fixed,
            }),
            None => offset.map(TimezoneInfo::FixedOffset),
        };
        Ok(Self { date, time, zone })
    }

    /// Refuses an offset that contradicts the zone beside it.
    fn checked(self) -> Result<Self> {
        if let (Some(zone), Some(local)) = (&self.zone, self.local()) {
            zone.check(&local)?;
        }
        Ok(self)
    }

    /// The type of value these parts make.
    #[must_use]
    pub fn temporal_type(&self) -> TemporalType {
        match (self.date, self.time, self.zone) {
            (Some(_), None, _) => TemporalType::Date,
            (Some(_), Some(_), None) => TemporalType::LocalDateTime,
            (Some(_), Some(_), Some(_)) => TemporalType::DateTime,
            (None, _, None) => TemporalType::LocalTime,
            (None, _, Some(_)) => TemporalType::Time,
        }
    }

    /// The date and time; a date alone begins at midnight.
    #[must_use]
    pub fn local(&self) -> Option<NaiveDateTime> {
        Some(self.date?.and_time(self.time.unwrap_or(NaiveTime::MIN)))
    }

    /// The instant in UTC, which is also the zone of a text that names none.
    ///
    /// # Errors
    ///
    /// Fails without a date, which has no substitute, and where a zone skips
    /// the time.
    pub fn utc(&self) -> Result<NaiveDateTime> {
        let local = self
            .local()
            .ok_or_else(|| anyhow!("a time without a date is no instant"))?;
        let Some(zone) = &self.zone else {
            return Ok(local);
        };
        let offset = zone.offset_for_local(&local)?;
        Ok(super::add_seconds(
            local,
            -i64::from(offset.local_minus_utc()),
        )?)
    }
}

/// Reads an instant: a date and time in UTC unless the text says otherwise.
///
/// Every form of [`TemporalParts::parse`] with a date; a date alone is its
/// midnight.
///
/// # Errors
///
/// Fails if the text has none of these forms or gives no date.
///
/// # Examples
///
/// ```
/// use uni_common::datetime::parse_datetime_utc;
///
/// let noon = parse_datetime_utc("2020-01-01T13:00+01:00[Europe/Paris]")?;
/// assert_eq!(noon, parse_datetime_utc("2020-01-01 12:00:00")?);
/// assert!(parse_datetime_utc("12:00").is_err());
/// # Ok::<(), anyhow::Error>(())
/// ```
pub fn parse_datetime_utc(text: &str) -> Result<DateTime<Utc>> {
    TemporalParts::parse(text)
        .and_then(|read| read.utc())
        .map(|utc| utc.and_utc())
        .map_err(|e| anyhow!("Invalid datetime format: {text} ({e})"))
}

/// Reads a duration in ISO 8601 form, or like `1d2h30m` and `90s`.
///
/// `P1Y2M3W4DT5H6M7.8S` with any of the parts, each with a sign and a
/// fraction, or `P2012-02-02T14:37:21.545`. What is left of a month becomes
/// days and time at the average Gregorian month, what is left of a day time.
/// Digits past the nanosecond are dropped.
///
/// # Errors
///
/// Fails if `text` has none of these forms, or its months or days do not fit
/// 32 bits or its time 64 bits of nanoseconds.
///
/// # Examples
///
/// ```
/// use uni_common::datetime::{CypherDuration, parse_duration};
///
/// assert_eq!(parse_duration("P1M1DT1.001S")?, CypherDuration::new(1, 1, 1_001_000_000));
/// assert!(parse_duration("paris").is_err());
/// assert!(parse_duration("P9000000000Y").is_err());
/// # Ok::<(), anyhow::Error>(())
/// ```
pub fn parse_duration(text: &str) -> Result<CypherDuration> {
    let text = text.trim();
    let Some(body) = text.strip_prefix(['P', 'p']) else {
        return parse_short_duration(text);
    };
    if is_date_shaped(body) {
        return parse_clock_duration(body);
    }

    let mut parts = DurationParts::default();
    let mut number = String::new();
    let mut in_time = false;
    // Whether a number and its unit must follow, as after `P` and `T`.
    let mut wants_more = true;
    for c in body.chars() {
        if c.is_ascii_digit() || matches!(c, '.' | '-' | '+') {
            number.push(c);
            continue;
        }
        if matches!(c, 'T' | 't') && number.is_empty() && !in_time {
            in_time = true;
            wants_more = true;
            continue;
        }
        let unit = match (c.to_ascii_uppercase(), in_time) {
            ('Y', false) => DurationUnit::Months(12),
            ('M', false) => DurationUnit::Months(1),
            ('W', false) => DurationUnit::Days(7),
            ('D', false) => DurationUnit::Days(1),
            ('H', true) => DurationUnit::Nanos(NANOS_PER_HOUR),
            ('M', true) => DurationUnit::Nanos(NANOS_PER_MINUTE),
            ('S', true) => DurationUnit::Nanos(NANOS_PER_SECOND),
            _ => {
                return Err(anyhow!(
                    "Invalid ISO 8601 duration '{text}': unexpected '{c}'"
                ));
            }
        };
        parts.add(read_number(&number, text)?, unit)?;
        number.clear();
        wants_more = false;
    }
    // A number no designator closes (`P0`), or nothing at all (`P`, `PT`).
    if !number.is_empty() || wants_more {
        return Err(anyhow!(
            "Invalid ISO 8601 duration '{text}': a number and its unit must follow"
        ));
    }
    Ok(parts.finish()?)
}

/// Reads `1d2h30m`, `90s`, or a bare number of seconds.
fn parse_short_duration(text: &str) -> Result<CypherDuration> {
    let mut parts = DurationParts::default();
    let mut number = String::new();
    let mut any = false;
    for c in text.chars() {
        if c.is_ascii_digit() || matches!(c, '.' | '-' | '+') {
            number.push(c);
            continue;
        }
        if c == ' ' && number.is_empty() {
            continue;
        }
        let unit = match c {
            'w' => DurationUnit::Days(7),
            'd' => DurationUnit::Days(1),
            'h' => DurationUnit::Nanos(NANOS_PER_HOUR),
            'm' => DurationUnit::Nanos(NANOS_PER_MINUTE),
            's' => DurationUnit::Nanos(NANOS_PER_SECOND),
            _ => return Err(anyhow!("Invalid duration '{text}': unexpected '{c}'")),
        };
        parts.add(read_number(&number, text)?, unit)?;
        number.clear();
        any = true;
    }
    if !number.is_empty() {
        parts.add(
            read_number(&number, text)?,
            DurationUnit::Nanos(NANOS_PER_SECOND),
        )?;
        any = true;
    }
    if !any {
        return Err(anyhow!("Invalid duration '{text}'"));
    }
    Ok(parts.finish()?)
}

/// Reads the rest of `P2012-02-02T14:37:21.545`.
fn parse_clock_duration(body: &str) -> Result<CypherDuration> {
    let invalid = || anyhow!("Invalid date-time style duration 'P{body}'");
    let (date, clock) = match body.split_once(['T', 't']) {
        Some((date, clock)) => (date, Some(clock)),
        None => (body, None),
    };
    let mut parts = DurationParts::default();
    let mut read = |text: &str, separator: char, units: [DurationUnit; 3]| -> Result<()> {
        let fields: Vec<&str> = text.split(separator).collect();
        if fields.len() != units.len() {
            return Err(invalid());
        }
        for (field, unit) in fields.into_iter().zip(units) {
            if !field.starts_with(|c: char| c.is_ascii_digit()) {
                return Err(invalid());
            }
            parts.add(Decimal::parse(field).ok_or_else(invalid)?, unit)?;
        }
        Ok(())
    };
    read(
        date,
        '-',
        [
            DurationUnit::Months(12),
            DurationUnit::Months(1),
            DurationUnit::Days(1),
        ],
    )?;
    if let Some(clock) = clock {
        read(
            clock,
            ':',
            [
                DurationUnit::Nanos(NANOS_PER_HOUR),
                DurationUnit::Nanos(NANOS_PER_MINUTE),
                DurationUnit::Nanos(NANOS_PER_SECOND),
            ],
        )?;
    }
    Ok(parts.finish()?)
}

fn read_number(digits: &str, text: &str) -> Result<Decimal> {
    if digits.is_empty() {
        // Passing over it is what let `paris` be a duration of zero.
        return Err(anyhow!(
            "Invalid duration '{text}': a unit with no number before it"
        ));
    }
    Decimal::parse(digits)
        .ok_or_else(|| anyhow!("Invalid duration '{text}': '{digits}' is no number in range"))
}

/// Whether the text after `P` begins like `2012-…`.
fn is_date_shaped(body: &str) -> bool {
    let bytes = body.as_bytes();
    bytes.len() >= 10 && bytes[0].is_ascii_digit() && bytes[4] == b'-'
}

/// Splits a `[name]` off the end.
fn split_zone_name(text: &str) -> Result<(&str, Option<&str>)> {
    let Some((base, rest)) = text.split_once('[') else {
        return Ok((text, None));
    };
    let name = rest
        .strip_suffix(']')
        .ok_or_else(|| anyhow!("Unclosed timezone name in '{text}'"))?;
    Ok((base, Some(name)))
}

/// The date before the first `T` or space, and what follows.
fn split_date_and_time(text: &str) -> Option<(NaiveDate, &str)> {
    let (date, rest) = text.split_once(['T', 't', ' '])?;
    Some((read_date(date)?, rest))
}

/// Reads a time and its offset; `None` if it is no time.
fn read_clock(text: &str) -> Result<Option<(NaiveTime, Option<FixedOffset>)>> {
    // A minus belongs to the offset once two digits of the hour are there.
    let sign = || text.rfind(['+', '-']).filter(|at| *at >= 2);
    let (time, offset) = if let Some(time) = text.strip_suffix(['Z', 'z']) {
        (time, Some("Z"))
    } else if let Some((time, offset)) = sign().and_then(|at| text.split_at_checked(at)) {
        (time, Some(offset))
    } else {
        (text, None)
    };
    let Some(time) = read_time(time.trim_end()) else {
        return Ok(None);
    };
    Ok(Some((time, offset.map(parse_offset).transpose()?)))
}

/// Reads a time of day without an offset.
pub(super) fn read_time(text: &str) -> Option<NaiveTime> {
    read_plain_time(text).or_else(|| read_any_time(text))
}

/// [`read_time`] for `HH:MM` and `HH:MM:SS`, with up to nine decimals.
///
/// Nearly every time has one of these forms, and [`read_any_time`] interprets
/// a format string for each it reads. `None` leaves the answer to that.
fn read_plain_time(text: &str) -> Option<NaiveTime> {
    /// The nanoseconds in the first decimal of a second.
    const FIRST_DECIMAL: u32 = 100_000_000;

    let (hour, minute, rest) = match text.as_bytes() {
        [h1, h2, b':', m1, m2, rest @ ..] => (number([*h1, *h2])?, number([*m1, *m2])?, rest),
        _ => return None,
    };
    let (second, decimals) = match rest {
        [] => (0, &[][..]),
        [b':', s1, s2] => (number([*s1, *s2])?, &[][..]),
        [b':', s1, s2, b'.', decimals @ ..] if (1..=9).contains(&decimals.len()) => {
            (number([*s1, *s2])?, decimals)
        }
        _ => return None,
    };
    let mut nanos = 0;
    let mut worth = FIRST_DECIMAL;
    for decimal in decimals {
        nanos += number([*decimal])? * worth;
        worth /= 10;
    }
    NaiveTime::from_hms_nano_opt(hour, minute, second, nanos)
}

/// The number `digits` spell; `None` if one is no digit.
fn number<const N: usize>(digits: [u8; N]) -> Option<u32> {
    digits.iter().try_fold(0, |read, digit| {
        digit
            .is_ascii_digit()
            .then(|| read * 10 + u32::from(digit - b'0'))
    })
}

/// [`read_time`] for every form.
fn read_any_time(text: &str) -> Option<NaiveTime> {
    ["%H:%M:%S%.f", "%H:%M"]
        .iter()
        .find_map(|format| NaiveTime::parse_from_str(text, format).ok())
        .or_else(|| try_parse_compact_time(text))
        // The 60th second is no time of day here: it would be the next minute's.
        .filter(|time| time.nanosecond() < 1_000_000_000)
}

/// Reads a date.
fn read_date(text: &str) -> Option<NaiveDate> {
    read_plain_date(text).or_else(|| read_any_date(text))
}

/// [`read_date`] for `YYYY-MM-DD`, as [`read_plain_time`] is for times.
fn read_plain_date(text: &str) -> Option<NaiveDate> {
    let [y1, y2, y3, y4, b'-', m1, m2, b'-', d1, d2] = text.as_bytes() else {
        return None;
    };
    let year = number([*y1, *y2, *y3, *y4])?;
    NaiveDate::from_ymd_opt(
        year.try_into().ok()?,
        number([*m1, *m2])?,
        number([*d1, *d2])?,
    )
}

/// [`read_date`] for every form.
fn read_any_date(text: &str) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .ok()
        .or_else(|| try_parse_compact_date(text))
}

/// A date and time outside the range of nanoseconds, as text carries it.
///
/// The constructors, and arithmetic on dates and times, answer such an instant
/// as the text a value in range would render as, since a
/// [`TemporalValue`](crate::TemporalValue) counts nanoseconds in 64 bits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CarriedInstant {
    /// Whether it has an offset: a `DATETIME`, not a `LOCAL DATETIME`.
    pub zoned: bool,
    /// Nanoseconds since 1970-01-01T00:00, in UTC if it has an offset.
    pub nanos: i128,
}

/// The instant `text` carries because no value can.
///
/// `None` for every other text, one that spells a date and time in range
/// included: that is text, whatever it looks like.
///
/// # Examples
///
/// ```
/// use uni_common::datetime::carried_instant;
///
/// assert!(carried_instant("1600-01-01T00:00Z").unwrap().zoned);
/// assert!(!carried_instant("9999-12-31T23:59").unwrap().zoned);
/// assert_eq!(carried_instant("2020-01-01T00:00Z"), None);
/// assert_eq!(carried_instant("1600 people"), None);
/// ```
#[must_use]
pub fn carried_instant(text: &str) -> Option<CarriedInstant> {
    // Every string that is ordered passes here, so the rare case is told from
    // the first bytes: `YYYY-MM-DDTHH:MM`, or a signed year of more digits.
    let bytes = text.as_bytes();
    match bytes.first()? {
        b'0'..=b'9'
            if bytes.get(10) == Some(&b'T')
                && bytes.get(4) == Some(&b'-')
                && !(b"1678"..=b"2261").contains(&&[bytes[0], bytes[1], bytes[2], bytes[3]]) => {}
        b'+' | b'-' if bytes.len() >= 17 && bytes.contains(&b'T') => {}
        _ => return None,
    }
    let read = instant_of(text)?;
    i64::try_from(read.nanos).is_err().then_some(read)
}

/// Whether `s` spells a date and time outside
/// [`MIN_DATETIME`](super::MIN_DATETIME) to
/// [`MAX_DATETIME`](super::MAX_DATETIME), in any form read here.
///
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
    instant_of(s).is_some_and(|read| i64::try_from(read.nanos).is_err())
}

/// The instant of a text with a date and a time, however far.
fn instant_of(text: &str) -> Option<CarriedInstant> {
    // Not `parse`: a text of an older time zone database may give an offset
    // its zone no longer has, and is out of range all the same.
    let Ok(read) = TemporalParts::read(text, false) else {
        // Past the years of the calendar.
        return WideDateTime::parse_with_time(text).map(|wide| CarriedInstant {
            zoned: false,
            nanos: wide.nanos(),
        });
    };
    read.time?;
    let local = wide_nanos(read.local()?);
    let offset = match &read.zone {
        None => 0,
        Some(TimezoneInfo::Named {
            offset: Some(given),
            ..
        }) => given.local_minus_utc(),
        Some(zone) => zone
            .offset_for_local(&read.local()?)
            .ok()?
            .local_minus_utc(),
    };
    Some(CarriedInstant {
        zoned: read.zone.is_some(),
        nanos: local - i128::from(offset) * i128::from(NANOS_PER_SECOND),
    })
}

/// The type of value `text` spells, in a form with separators.
///
/// `None` for the forms of digits alone, which may as well be a number, and
/// for every text the readers here refuse.
///
/// # Examples
///
/// ```
/// use uni_common::TemporalType;
/// use uni_common::datetime::classify_temporal;
///
/// assert_eq!(classify_temporal("12:31:14+01:00"), Some(TemporalType::Time));
/// assert_eq!(classify_temporal("2015"), None);
/// assert_eq!(classify_temporal("paris"), None);
/// ```
#[must_use]
pub fn classify_temporal(text: &str) -> Option<TemporalType> {
    if text.starts_with(['P', 'p']) {
        return parse_duration(text).ok().map(|_| TemporalType::Duration);
    }
    let at = |i: usize| text.as_bytes().get(i).copied();
    let separated = at(2) == Some(b':') || (at(4) == Some(b'-') && at(7) == Some(b'-'));
    separated
        .then(|| TemporalParts::parse(text).ok())
        .flatten()
        .map(|read| read.temporal_type())
}

/// Convert a 1-based ISO weekday number (1=Mon, 7=Sun) to a `chrono::Weekday`.
fn iso_weekday(d: u32) -> Option<Weekday> {
    match d {
        1 => Some(Weekday::Mon),
        2 => Some(Weekday::Tue),
        3 => Some(Weekday::Wed),
        4 => Some(Weekday::Thu),
        5 => Some(Weekday::Fri),
        6 => Some(Weekday::Sat),
        7 => Some(Weekday::Sun),
        _ => None,
    }
}

/// Try parsing an ISO 8601 date string (compact or with separators).
///
/// Supports:
/// - `YYYYMMDD` (8 digits, e.g., `19840711` -> 1984-07-11)
/// - `YYYYDDD`  (7 digits, e.g., `1984183` -> ordinal day 183 of 1984)
/// - `YYYYMM`   (6 digits, e.g., `201507` -> 2015-07-01)
/// - `YYYY`     (4 digits, e.g., `2015` -> 2015-01-01)
/// - `YYYYWww`  (e.g., `1984W30` -> Monday of ISO week 30 of 1984)
/// - `YYYYWwwD` (e.g., `1984W305` -> day 5 of ISO week 30 of 1984)
/// - `YYYY-Www-D` / `YYYY-Www` (separator ISO week dates)
/// - `YYYY-DDD` (separator ordinal date)
/// - `YYYY-MM`  (separator year-month)
fn try_parse_compact_date(s: &str) -> Option<NaiveDate> {
    // The fields are cut out by position, so no character may take two bytes.
    if !s.is_ascii() {
        return None;
    }

    // 1. Separator ISO week dates: YYYY-Www-D (10 chars) or YYYY-Www (8 chars)
    if let Some(w_pos) = s.find("-W") {
        if w_pos == 4 {
            let year: i32 = s[..4].parse().ok()?;
            let after_w = &s[w_pos + 2..]; // skip "-W"
            // YYYY-Www-D (exactly 4 chars after W: "ww-D")
            if after_w.len() == 4 && after_w.as_bytes()[2] == b'-' {
                let week: u32 = after_w[..2].parse().ok()?;
                let d: u32 = after_w[3..4].parse().ok()?;
                let weekday = iso_weekday(d)?;
                return NaiveDate::from_isoywd_opt(year, week, weekday);
            }
            // YYYY-Www (exactly 2 chars after W: "ww")
            if after_w.len() == 2 && after_w.chars().all(|c| c.is_ascii_digit()) {
                let week: u32 = after_w.parse().ok()?;
                return NaiveDate::from_isoywd_opt(year, week, Weekday::Mon);
            }
        }
        return None;
    }

    // 2. Compact ISO week dates: YYYYWww or YYYYWwwD
    if let Some(w_pos) = s.find('W') {
        if w_pos == 4 && s.len() >= 7 {
            let year: i32 = s[..4].parse().ok()?;
            let after_w = &s[w_pos + 1..];
            if after_w.len() == 2 || after_w.len() == 3 {
                let week: u32 = after_w[..2].parse().ok()?;
                let weekday = if after_w.len() == 3 {
                    let d: u32 = after_w[2..3].parse().ok()?;
                    iso_weekday(d)?
                } else {
                    Weekday::Mon
                };
                return NaiveDate::from_isoywd_opt(year, week, weekday);
            }
        }
        return None;
    }

    // 3. Separator formats with dash (no W present)
    if s.len() >= 7 && s.as_bytes()[4] == b'-' && s[..4].chars().all(|c| c.is_ascii_digit()) {
        let year: i32 = s[..4].parse().ok()?;
        let after_dash = &s[5..];

        // YYYY-DDD (separator ordinal date): 3 trailing digits, total 8 chars
        if after_dash.len() == 3 && after_dash.chars().all(|c| c.is_ascii_digit()) {
            let ordinal: u32 = after_dash.parse().ok()?;
            return NaiveDate::from_yo_opt(year, ordinal);
        }

        // YYYY-MM (separator year-month): 2 trailing digits, total 7 chars
        if after_dash.len() == 2 && after_dash.chars().all(|c| c.is_ascii_digit()) {
            let month: u32 = after_dash.parse().ok()?;
            return NaiveDate::from_ymd_opt(year, month, 1);
        }
    }

    // 4. All-digit compact formats
    if !s.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }

    match s.len() {
        // YYYYMMDD
        8 => {
            let year: i32 = s[..4].parse().ok()?;
            let month: u32 = s[4..6].parse().ok()?;
            let day: u32 = s[6..8].parse().ok()?;
            NaiveDate::from_ymd_opt(year, month, day)
        }
        // YYYYDDD (ordinal date)
        7 => {
            let year: i32 = s[..4].parse().ok()?;
            let ordinal: u32 = s[4..7].parse().ok()?;
            NaiveDate::from_yo_opt(year, ordinal)
        }
        // YYYYMM (compact year-month)
        6 => {
            let year: i32 = s[..4].parse().ok()?;
            let month: u32 = s[4..6].parse().ok()?;
            NaiveDate::from_ymd_opt(year, month, 1)
        }
        // YYYY (year only)
        4 => {
            let year: i32 = s.parse().ok()?;
            NaiveDate::from_ymd_opt(year, 1, 1)
        }
        _ => None,
    }
}

/// Try parsing a compact ISO 8601 time string (no colon separators).
///
/// Supports:
/// - `HHMMSS`       (6 digits, e.g., `143000` -> 14:30:00)
/// - `HHMMSS.fff..` (6 digits + fractional, e.g., `143000.123456789` -> 14:30:00.123456789)
/// - `HHMM`         (4 digits, e.g., `1430` -> 14:30:00)
fn try_parse_compact_time(s: &str) -> Option<NaiveTime> {
    // Split on '.' for fractional seconds
    let (integer_part, frac_part) = if let Some(dot_pos) = s.find('.') {
        (&s[..dot_pos], Some(&s[dot_pos + 1..]))
    } else {
        (s, None)
    };

    // Both parts must be all digits
    if !s.is_ascii() || !integer_part.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }

    match integer_part.len() {
        // HHMMSS or HHMMSS.fff
        6 => {
            let hour: u32 = integer_part[..2].parse().ok()?;
            let min: u32 = integer_part[2..4].parse().ok()?;
            let sec: u32 = integer_part[4..6].parse().ok()?;
            if let Some(frac) = frac_part {
                if frac.is_empty() || !frac.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                // Digits past the nanosecond are dropped.
                let mut frac_str = frac.to_string();
                if frac_str.len() > 9 {
                    frac_str.truncate(9);
                }
                while frac_str.len() < 9 {
                    frac_str.push('0');
                }
                let nanos: u32 = frac_str.parse().ok()?;
                NaiveTime::from_hms_nano_opt(hour, min, sec, nanos)
            } else {
                NaiveTime::from_hms_opt(hour, min, sec)
            }
        }
        // HHMM
        4 => {
            if frac_part.is_some() {
                return None; // HHMM.fff doesn't make sense
            }
            let hour: u32 = integer_part[..2].parse().ok()?;
            let min: u32 = integer_part[2..4].parse().ok()?;
            NaiveTime::from_hms_opt(hour, min, 0)
        }
        // HH (hour only)
        2 => {
            if frac_part.is_some() {
                return None; // HH.fff doesn't make sense
            }
            let hour: u32 = integer_part.parse().ok()?;
            NaiveTime::from_hms_opt(hour, 0, 0)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::super::arith::NANOS_PER_DAY;
    use super::super::{MAX_DATETIME, MIN_DATETIME};
    use super::*;

    /// Every text one change away from one of `forms`: cut short, or with a
    /// character replaced or added at any place.
    fn near(forms: &[&str]) -> Vec<String> {
        let mut texts: Vec<String> = Vec::new();
        for form in forms {
            for at in 0..=form.len() {
                let (Some(before), Some(after)) = (form.get(..at), form.get(at..)) else {
                    continue;
                };
                texts.push(before.to_string());
                for c in "0123456789:-+., TtWZz/é".chars() {
                    texts.push(format!("{before}{c}{after}"));
                    let mut rest = after.chars();
                    rest.next();
                    texts.push(format!("{before}{c}{}", rest.as_str()));
                }
            }
        }
        texts
    }

    #[test]
    #[cfg_attr(miri, ignore = "thousands of texts: too many for Miri")]
    fn the_plain_forms_read_as_every_form_does() {
        let dates = [
            "2020-01-01",
            "2020-02-29",
            "2019-02-29",
            "2020-12-31",
            "0000-01-01",
            "9999-12-31",
            "-0001-01-01",
            "+12000-01-01",
            "2020-1-1",
            "2020-001",
            "2020-01",
            "2020",
            "20200101",
            "2020-W30-2",
            "2020W302",
            "",
        ];
        let mut plain = 0;
        for text in near(&dates) {
            if let Some(date) = read_plain_date(&text) {
                assert_eq!(Some(date), read_any_date(&text), "{text:?}");
                plain += 1;
            }
            assert_eq!(read_date(&text), read_any_date(&text), "{text:?}");
        }
        assert!(plain > 0);

        let times = [
            "00:00",
            "21:40",
            "23:59:59",
            "23:59:60",
            "24:00",
            "21:40:32.1",
            "21:40:32.142",
            "21:40:32.000000001",
            "21:40:32.999999999",
            "21:40:32.1234567891",
            "21:40:32.",
            "2140",
            "214032.142",
            "9:05",
            "",
        ];
        let mut plain = 0;
        for text in near(&times) {
            if let Some(time) = read_plain_time(&text) {
                assert_eq!(Some(time), read_any_time(&text), "{text:?}");
                plain += 1;
            }
            assert_eq!(read_time(&text), read_any_time(&text), "{text:?}");
        }
        assert!(plain > 0);

        // The forms a statement writes most are plain ones.
        assert!(read_plain_date("2024-01-01").is_some());
        for text in ["00:00", "00:00:07", "00:00:07.123456789"] {
            assert!(read_plain_time(text).is_some(), "{text}");
        }
    }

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

    #[test]
    fn only_an_instant_out_of_range_is_carried() {
        let nanos = |text| {
            carried_instant(text)
                .unwrap_or_else(|| panic!("{text}"))
                .nanos
        };
        // In UTC, whatever the offset.
        assert!(nanos("1600-01-01T10:00+05:00") < nanos("1600-01-01T09:00Z"));
        assert!(nanos("-999999999-01-01T00:00") < nanos("-0001-01-01T00:00"));
        assert!(nanos("+12000-01-01T00:00") < nanos("+999999999-12-31T23:59:59"));
        for text in [
            "2020-01-01T00:00Z",
            "2020-01-01T09:00-05:00",
            "1600-01-01",
            "1600-01-01 00:00",
            "+1600",
            "12:00",
            "P1D",
            "1600-01-01Tea",
            "é600-01-01T00:00",
        ] {
            assert_eq!(carried_instant(text), None, "{text}");
        }
    }

    /// Every entrance reads through these, so one table covers them.
    #[test]
    fn each_form_reads_as_what_it_says() {
        use TemporalType as T;
        for (text, kind, want) in [
            ("2015-07-21", T::Date, "2015-07-21T00:00:00"),
            ("20150721", T::Date, "2015-07-21T00:00:00"),
            ("2015-07", T::Date, "2015-07-01T00:00:00"),
            ("201507", T::Date, "2015-07-01T00:00:00"),
            ("2015-W30-2", T::Date, "2015-07-21T00:00:00"),
            ("2015W302", T::Date, "2015-07-21T00:00:00"),
            ("2015-W30", T::Date, "2015-07-20T00:00:00"),
            ("2015-202", T::Date, "2015-07-21T00:00:00"),
            ("2015202", T::Date, "2015-07-21T00:00:00"),
            ("2015", T::Date, "2015-01-01T00:00:00"),
            (
                "2015-07-21T21:40:32.142",
                T::LocalDateTime,
                "2015-07-21T21:40:32.142",
            ),
            (
                "2015-07-21 21:40:32",
                T::LocalDateTime,
                "2015-07-21T21:40:32",
            ),
            (
                "2015-W30-2T214032.142",
                T::LocalDateTime,
                "2015-07-21T21:40:32.142",
            ),
            ("2015-07-21T21", T::LocalDateTime, "2015-07-21T21:00:00"),
            ("2015-07-21T21:40Z", T::DateTime, "2015-07-21T21:40:00"),
            (
                "2015-07-21T21:40:32+0100",
                T::DateTime,
                "2015-07-21T20:40:32",
            ),
            (
                "2015-07-21 21:40:32 +0100",
                T::DateTime,
                "2015-07-21T20:40:32",
            ),
            ("20150721T2140-0730", T::DateTime, "2015-07-22T05:10:00"),
            (
                "2015-07-21T21:40-04[America/New_York]",
                T::DateTime,
                "2015-07-22T01:40:00",
            ),
            (
                "2015-07-21T21:40[Europe/London]",
                T::DateTime,
                "2015-07-21T20:40:00",
            ),
        ] {
            let read = TemporalParts::parse(text).unwrap_or_else(|e| panic!("{text}: {e}"));
            assert_eq!(read.temporal_type(), kind, "{text}");
            let utc = read.utc().unwrap();
            assert_eq!(
                utc.format("%Y-%m-%dT%H:%M:%S%.f").to_string(),
                want,
                "{text}"
            );
        }
        for text in ["21:40", "21:40:32.142", "214032.142"] {
            let read = TemporalParts::parse(text).unwrap();
            assert_eq!(read.temporal_type(), T::LocalTime, "{text}");
            assert!(read.utc().is_err(), "{text} has no date");
        }
        assert_eq!(
            TemporalParts::parse("21:40+0100").unwrap().temporal_type(),
            T::Time
        );
        assert_eq!(
            TemporalParts::parse_time("2140-02")
                .unwrap()
                .temporal_type(),
            T::Time
        );
    }

    #[test]
    fn what_there_is_not_is_refused() {
        for text in [
            "",
            "hello",
            "2015-02-30",
            "2015-13-01",
            "2015-367",
            "2015-W54",
            "2015-07-21T24:00",
            "2015-07-21T23:59:60",
            "2015-07-21T21:40+01:0",
            "2015-07-21T21:40+01:60",
            "2015-07-21T21:40+24:00",
            "2015-07-21T21:40+01:00 or so",
            "2015-07-21T21:40[Europe/Nowhere]",
            "2015-07-21T21:40[Europe/London",
            // Berlin is an hour or two ahead, never five.
            "2015-07-21T21:40+05:00[Europe/Berlin]",
            // The clocks went from two to three.
            "2015-03-29T02:30+01:00[Europe/Berlin]",
        ] {
            assert!(TemporalParts::parse(text).is_err(), "{text:?}");
        }
    }

    #[test]
    fn an_offset_tells_the_two_hours_of_one_clock_apart() {
        let utc = |text| parse_datetime_utc(text).unwrap().timestamp();
        let first = utc("2015-10-25T02:30+02:00[Europe/Berlin]");
        let second = utc("2015-10-25T02:30+01:00[Europe/Berlin]");
        assert_eq!(second - first, 3_600);
        assert_eq!(utc("2015-10-25T02:30[Europe/Berlin]"), first);
    }

    #[test]
    fn durations_are_read_exactly() {
        let day = NANOS_PER_DAY;
        for (text, months, days, nanos) in [
            ("P1Y2M3W4DT5H6M7.8S", 14, 25, 18_367_800_000_000),
            ("p1y2m3w4dt5h6m7.8s", 14, 25, 18_367_800_000_000),
            ("PT1.001S", 0, 0, 1_001_000_000),
            ("PT0.000000001S", 0, 0, 1),
            ("PT9007199.254740993S", 0, 0, 9_007_199_254_740_993),
            ("P0.5D", 0, 0, day / 2),
            ("P0.5W", 0, 3, day / 2),
            // Half of 2 629 746 s: 15 days and 18 873 s.
            ("P5.5M", 5, 15, 18_873_000_000_000),
            ("P0.5Y", 6, 0, 0),
            ("P-1DT-2H", 0, -1, -7_200_000_000_000),
            ("PT-0.5S", 0, 0, -500_000_000),
            ("P2012-02-02T14:37:21.545", 24_146, 2, 52_641_545_000_000),
            ("1d2h30m", 0, 1, 9_000_000_000_000),
            ("1d 2h", 0, 1, 7_200_000_000_000),
            ("90s", 0, 0, 90_000_000_000),
            ("90", 0, 0, 90_000_000_000),
        ] {
            let want = CypherDuration::new(months, days, nanos);
            assert_eq!(parse_duration(text).unwrap(), want, "{text}");
        }
        for text in [
            "",
            " ",
            "P",
            "PT",
            "P0",
            "paris",
            "P1H",
            "PT1D",
            "P1DT",
            "P1D!",
            "!",
            "1x",
            "PT1.2.3S",
            "P2012-02-02T14:37",
            "P9223372036854775807Y",
            "P4294967296D",
            "PT9223372037S",
            "PT9999999999999999999999999999999999999999S",
        ] {
            assert!(parse_duration(text).is_err(), "{text:?}");
        }
    }
}
