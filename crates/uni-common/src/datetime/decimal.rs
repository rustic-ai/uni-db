// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Exact decimals and ratios for the parts of a duration.
//!
//! `PT1.001S` is 1 001 000 000 nanoseconds. As a float times a thousand
//! million it was one less, and a count above 2^53 lost its last digits.

// Rust guideline compliant

#![cfg_attr(
    not(test),
    deny(
        clippy::arithmetic_side_effects,
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        clippy::cast_sign_loss
    )
)]

/// What one is counted as: 18 decimal places.
///
/// Nine more than a nanosecond has. The largest whole number beside them is
/// some 1.7 * 10^20, above every 64-bit count.
const ONE: i128 = 1_000_000_000_000_000_000;
/// The decimal places of [`ONE`].
const PLACES: usize = 18;

/// A decimal number with 18 places.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Decimal(i128);

impl Decimal {
    /// The number `text` spells: a sign, digits, and a point with digits.
    ///
    /// Digits past the 18th place are dropped. `None` for anything else and
    /// for a number of more than some 10^20.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_common::datetime::Decimal;
    ///
    /// assert_eq!(Decimal::parse("-1.50"), Decimal::from_f64(-1.5));
    /// assert_eq!(Decimal::parse("."), None);
    /// assert_eq!(Decimal::parse("1e3"), None);
    /// ```
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let (negative, digits) = match text.strip_prefix('-') {
            Some(rest) => (true, rest),
            None => (false, text.strip_prefix('+').unwrap_or(text)),
        };
        let (whole, places) = digits.split_once('.').unwrap_or((digits, ""));
        if whole.is_empty() && places.is_empty() {
            return None;
        }
        if !whole
            .bytes()
            .chain(places.bytes())
            .all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let number = |digits: &str| -> Option<i128> {
            if digits.is_empty() {
                Some(0)
            } else {
                digits.parse().ok()
            }
        };
        let places: String = places
            .chars()
            .chain(std::iter::repeat('0'))
            .take(PLACES)
            .collect();
        let value = number(whole)?
            .checked_mul(ONE)?
            .checked_add(number(&places)?)?;
        Some(Self(if negative {
            value.checked_neg()?
        } else {
            value
        }))
    }

    /// The shortest decimal that reads as `value`, which is what was written.
    ///
    /// `None` for an infinity, NaN, and a number of more than some 10^20.
    #[must_use]
    pub fn from_f64(value: f64) -> Option<Self> {
        // `Display` of a float is that decimal, without an exponent.
        value
            .is_finite()
            .then(|| value.to_string())
            .and_then(|text| Self::parse(&text))
    }

    /// The number without its fraction, if 64 bits hold it.
    pub(super) fn trunc(self) -> Option<i64> {
        i64::try_from(self.0 / ONE).ok()
    }

    /// The fraction alone, with the sign of the number.
    pub(super) fn fraction(self) -> Self {
        Self(self.0 % ONE)
    }

    pub(super) fn checked_add(self, other: Self) -> Option<Self> {
        self.0.checked_add(other.0).map(Self)
    }

    pub(super) fn checked_mul(self, factor: i64) -> Option<Self> {
        self.0.checked_mul(i128::from(factor)).map(Self)
    }

    /// This many times `unit`, without what is left of one.
    pub(super) fn whole_of(self, unit: i64) -> Option<i128> {
        let unit = i128::from(unit);
        // In two steps: the product of all the digits may pass 128 bits.
        let of_whole = (self.0 / ONE).checked_mul(unit)?;
        let of_fraction = (self.0 % ONE).checked_mul(unit)?;
        of_whole.checked_add(of_fraction / ONE)
    }
}

impl From<i64> for Decimal {
    fn from(value: i64) -> Self {
        // 2^63 * 10^18 is below 2^127, so this never saturates.
        Self(i128::from(value).saturating_mul(ONE))
    }
}

/// A fraction in lowest terms, with a denominator above zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Ratio {
    numerator: i128,
    denominator: i128,
}

impl Ratio {
    /// `value` as a ratio.
    pub(super) fn of(value: Decimal) -> Self {
        // `ONE` is above zero, so there is a ratio.
        Self::reduced(value.0, ONE).unwrap_or(Self {
            numerator: 0,
            denominator: 1,
        })
    }

    /// One over `value`; `None` for zero.
    pub(super) fn one_over(value: Decimal) -> Option<Self> {
        Self::reduced(ONE, value.0)
    }

    /// One over `count`; `None` for zero.
    pub(super) fn one_in(count: u64) -> Option<Self> {
        Self::reduced(1, i128::from(count))
    }

    pub(super) fn numerator(&self) -> i128 {
        self.numerator
    }

    pub(super) fn denominator(&self) -> i128 {
        self.denominator
    }

    fn reduced(numerator: i128, denominator: i128) -> Option<Self> {
        if denominator == 0 {
            return None;
        }
        let (mut a, mut b) = (numerator.unsigned_abs(), denominator.unsigned_abs());
        while let Some(rest) = a.checked_rem(b) {
            (a, b) = (b, rest);
        }
        let common = i128::try_from(a).ok()?;
        let common = if denominator < 0 {
            common.checked_neg()?
        } else {
            common
        };
        Some(Self {
            numerator: numerator.checked_div(common)?,
            denominator: denominator.checked_div(common)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_plain_decimals_are_read() {
        for text in [
            "", "-", "+", ".", "-.", "1e3", "1,5", "--1", "1.2.3", "\u{661}", "NaN",
        ] {
            assert_eq!(Decimal::parse(text), None, "{text:?}");
        }
        for (text, value) in [
            ("5.", 5 * ONE),
            (".5", ONE / 2),
            ("-0.5", -ONE / 2),
            ("+3", 3 * ONE),
            ("0.0000000000000000019", 1),
        ] {
            assert_eq!(Decimal::parse(text), Some(Decimal(value)), "{text:?}");
        }
        assert_eq!(Decimal::from_f64(f64::MAX), None);
        assert_eq!(Decimal::from_f64(f64::NEG_INFINITY), None);
        assert_eq!(Decimal::from_f64(1.001), Decimal::parse("1.001"));
    }

    #[test]
    fn ratios_are_in_lowest_terms() {
        let ratio = |n, d| Ratio {
            numerator: n,
            denominator: d,
        };
        let half = Decimal::parse("-0.5").unwrap();
        assert_eq!(Ratio::of(half), ratio(-1, 2));
        assert_eq!(Ratio::one_over(half), Some(ratio(-2, 1)));
        assert_eq!(Ratio::of(Decimal::default()), ratio(0, 1));
        assert_eq!(Ratio::one_over(Decimal::default()), None);
        assert_eq!(Ratio::one_in(0), None);
    }
}
