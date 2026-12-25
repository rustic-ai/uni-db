// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Offsets from UTC and named time zones.

// Rust guideline compliant

use anyhow::{Result, anyhow};
use chrono::{FixedOffset, MappedLocalTime, NaiveDate, NaiveDateTime, NaiveTime, Offset, TimeZone};
use chrono_tz::Tz;

use crate::value::TemporalValue;

/// Where a wall clock stands: at an offset from UTC, or in a named zone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimezoneInfo {
    /// An offset, like `+01:00` or `Z`.
    FixedOffset(FixedOffset),
    /// A zone of the IANA database, like `Europe/Stockholm`.
    Named {
        /// The zone.
        zone: Tz,
        /// The offset given beside the name. It tells the two hours apart that
        /// one wall clock shows when summer time ends.
        offset: Option<FixedOffset>,
    },
}

impl TimezoneInfo {
    /// UTC as an offset.
    #[must_use]
    pub fn utc() -> Self {
        Self::FixedOffset(chrono::Utc.fix())
    }

    /// `seconds` east of UTC.
    ///
    /// # Errors
    ///
    /// Fails for a day or more.
    pub fn east(seconds: i32) -> Result<Self> {
        FixedOffset::east_opt(seconds)
            .map(Self::FixedOffset)
            .ok_or_else(|| anyhow!("Invalid timezone offset: {seconds} seconds"))
    }

    /// The zone a value stands in; `None` for a local or timeless one.
    ///
    /// # Errors
    ///
    /// Fails if the value names a zone there is not.
    pub fn of(value: &TemporalValue) -> Result<Option<Self>> {
        match value {
            TemporalValue::DateTime {
                offset_seconds,
                timezone_name: Some(name),
                ..
            } => Ok(Some(match parse_timezone(name)? {
                Self::Named { zone, .. } => Self::Named {
                    zone,
                    offset: FixedOffset::east_opt(*offset_seconds),
                },
                fixed => fixed,
            })),
            TemporalValue::DateTime { offset_seconds, .. }
            | TemporalValue::Time { offset_seconds, .. } => Self::east(*offset_seconds).map(Some),
            _ => Ok(None),
        }
    }

    /// The offset when the wall clock shows `local`.
    ///
    /// Where it shows `local` twice, the offset the zone came with if it is
    /// one of the two, and the earlier hour otherwise.
    ///
    /// # Errors
    ///
    /// Fails where the clock skips `local`.
    pub fn offset_for_local(&self, local: &NaiveDateTime) -> Result<FixedOffset> {
        let (zone, given) = match self {
            Self::FixedOffset(offset) => return Ok(*offset),
            Self::Named { zone, offset } => (zone, *offset),
        };
        match zone.offset_from_local_datetime(local) {
            MappedLocalTime::Single(offset) => Ok(offset.fix()),
            MappedLocalTime::Ambiguous(first, second) => {
                let second = second.fix();
                Ok(if given == Some(second) {
                    second
                } else {
                    first.fix()
                })
            }
            MappedLocalTime::None => Err(anyhow!(
                "Local time {local} does not exist in {zone}, where the clock skips it"
            )),
        }
    }

    /// The offset at a time of UTC.
    #[must_use]
    pub fn offset_for_utc(&self, utc: &NaiveDateTime) -> FixedOffset {
        match self {
            Self::FixedOffset(offset) => *offset,
            Self::Named { zone, .. } => zone.offset_from_utc_datetime(utc).fix(),
        }
    }

    /// The seconds east of UTC at noon of `date`, for a time without a date.
    ///
    /// # Errors
    ///
    /// Fails if the zone skips that noon.
    pub fn offset_seconds_on(&self, date: NaiveDate) -> Result<i32> {
        let noon = NaiveTime::MIN
            .overflowing_add_signed(chrono::TimeDelta::hours(12))
            .0;
        self.offset_for_local(&date.and_time(noon))
            .map(|offset| offset.local_minus_utc())
    }

    /// The zone's name, if it has one.
    #[must_use]
    pub fn name(&self) -> Option<&'static str> {
        match self {
            Self::FixedOffset(_) => None,
            Self::Named { zone, .. } => Some(zone.name()),
        }
    }

    /// The zone, if it is a named one.
    #[must_use]
    pub fn named(&self) -> Option<Tz> {
        match self {
            Self::FixedOffset(_) => None,
            Self::Named { zone, .. } => Some(*zone),
        }
    }

    /// Refuses an offset the named zone does not have at `local`.
    pub(super) fn check(&self, local: &NaiveDateTime) -> Result<()> {
        let Self::Named {
            zone,
            offset: Some(given),
        } = self
        else {
            return Ok(());
        };
        let there = zone.offset_from_local_datetime(local).map(|o| o.fix());
        if there.earliest() == Some(*given) || there.latest() == Some(*given) {
            return Ok(());
        }
        Err(anyhow!(
            "Offset {given} is not one of {zone} at {local}: give the offset or the zone"
        ))
    }
}

/// Reads a zone: the name of one, or an offset like `+01:00`.
///
/// # Errors
///
/// Fails if `text` is neither.
pub fn parse_timezone(text: &str) -> Result<TimezoneInfo> {
    let text = text.trim();
    if let Ok(zone) = text.parse::<Tz>() {
        return Ok(TimezoneInfo::Named { zone, offset: None });
    }
    parse_offset(text).map(TimezoneInfo::FixedOffset)
}

/// Reads an offset: `Z`, `+HH`, `+HHMM`, `+HHMMSS`, `+HH:MM` or `+HH:MM:SS`.
///
/// # Errors
///
/// Fails for any other form and for a day or more.
///
/// # Examples
///
/// ```
/// use uni_common::datetime::parse_offset;
///
/// assert_eq!(parse_offset("-0130")?.local_minus_utc(), -5_400);
/// assert!(parse_offset("+01:75").is_err());
/// assert!(parse_offset("+01:00 or so").is_err());
/// # Ok::<(), anyhow::Error>(())
/// ```
pub fn parse_offset(text: &str) -> Result<FixedOffset> {
    let text = text.trim();
    if matches!(text, "Z" | "z") {
        return Ok(chrono::Utc.fix());
    }
    let read = || {
        let (east, digits) = match text.as_bytes() {
            [b'+', digits @ ..] => (true, digits),
            [b'-', digits @ ..] => (false, digits),
            _ => return None,
        };
        let (hours, minutes, seconds) = match digits {
            [h1, h2] => ([h1, h2], None, None),
            [h1, h2, m1, m2] | [h1, h2, b':', m1, m2] => ([h1, h2], Some([m1, m2]), None),
            [h1, h2, m1, m2, s1, s2] | [h1, h2, b':', m1, m2, b':', s1, s2] => {
                ([h1, h2], Some([m1, m2]), Some([s1, s2]))
            }
            _ => return None,
        };
        let number = |pair: [&u8; 2]| {
            pair.iter()
                .all(|d| d.is_ascii_digit())
                .then(|| i32::from(*pair[0] - b'0') * 10 + i32::from(*pair[1] - b'0'))
        };
        let below_60 = |pair: Option<[&u8; 2]>| match pair {
            None => Some(0),
            Some(pair) => number(pair).filter(|n| *n < 60),
        };
        let total = number(hours)? * 3_600 + below_60(minutes)? * 60 + below_60(seconds)?;
        FixedOffset::east_opt(if east { total } else { -total })
    };
    read().ok_or_else(|| anyhow!("Unsupported timezone format: {text}"))
}
