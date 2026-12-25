// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The place in the order of text that reads as a date, a time or a duration.
//!
//! openCypher orders text by its characters, whatever it looks like, and
//! `uni_common::semantics` does. `ORDER BY`, `min`, `max`, `<`, `<=`, `>` and
//! `>=` still place text like `'2020-01-01T09:00-05:00'` by the instant it
//! names; issue #378 decides whether they stop. Until then this module is the
//! one place that does it. Only a value that is itself such text is read: text
//! inside a list or a map is text. Equality, `DISTINCT`, grouping and windows
//! never read text.

// Rust guideline compliant

use std::cmp::Ordering;

use uni_common::semantics::{self, Comparison};
use uni_common::{TemporalType, TemporalValue, Value};

use crate::datetime::{classify_temporal, parse_datetime_utc};
use crate::expr_eval::temporal_from_human_readable_str;

/// Text read as a temporal value.
struct Dated {
    /// The value, held at the first or last one representable when the text
    /// names an instant further out.
    value: Value,
    kind: TemporalType,
    /// The instant in nanoseconds when `value` could not hold it, else 0.
    beyond: i128,
}

/// Reads `text`, or `None` when it names no temporal value.
fn read(text: &str) -> Option<Dated> {
    let kind = classify_temporal(text)?;
    if let Some(value) = temporal_from_human_readable_str(text) {
        return Some(Dated {
            value: Value::Temporal(value),
            kind,
            beyond: 0,
        });
    }
    let nanos = nanos_beyond_range(text, kind)?;
    let nearest = if nanos < 0 { i64::MIN } else { i64::MAX };
    let value = match kind {
        TemporalType::LocalDateTime => TemporalValue::LocalDateTime {
            nanos_since_epoch: nearest,
        },
        _ => TemporalValue::DateTime {
            nanos_since_epoch: nearest,
            offset_seconds: 0,
            timezone_name: None,
        },
    };
    Some(Dated {
        value: Value::Temporal(value),
        kind,
        beyond: nanos,
    })
}

/// The instant of a datetime whose nanoseconds do not fit an `i64`.
///
/// Such a datetime is carried as text: a [`TemporalValue`] ends in 2262.
fn nanos_beyond_range(text: &str, kind: TemporalType) -> Option<i128> {
    let instant = match kind {
        TemporalType::LocalDateTime => parse_datetime_utc(&format!("{text}Z")),
        TemporalType::DateTime => parse_datetime_utc(text),
        _ => return None,
    }
    .ok()?;
    let nanos = i128::from(instant.timestamp()) * 1_000_000_000
        + i128::from(instant.timestamp_subsec_nanos());
    i64::try_from(nanos).is_err().then_some(nanos)
}

/// The bytes whose order is the order of `ORDER BY`, `min` and `max`.
///
/// [`semantics::order_key`], except that text which reads as a temporal value
/// stands with the value it names (issue #378), the text itself deciding between
/// two of one instant. Two values have the same key exactly when they are
/// equivalent.
///
/// # Examples
/// ```
/// use uni_common::Value;
/// use uni_query_functions::df_udfs::encode_cypher_sort_key;
///
/// let text = |s: &str| Value::String(s.into());
/// assert!(encode_cypher_sort_key(&text("a")) < encode_cypher_sort_key(&text("b")));
/// assert!(encode_cypher_sort_key(&Value::Int(1)) < encode_cypher_sort_key(&Value::Null));
/// ```
#[must_use]
pub fn encode_cypher_sort_key(value: &Value) -> Vec<u8> {
    if let Value::String(text) = value
        && let Some(dated) = read(text)
    {
        return key_of(&dated, value);
    }
    semantics::order_key(value)
}

/// The sort key of `text`, which reads as `dated`.
fn key_of(dated: &Dated, text: &Value) -> Vec<u8> {
    let mut key = semantics::order_key(&dated.value);
    // Flipping the sign bit makes the order of the bytes that of the numbers.
    key.extend_from_slice(&(dated.beyond ^ i128::MIN).to_be_bytes());
    key.extend_from_slice(&semantics::order_key(text));
    key
}

/// Compares `a` with `b` as `<`, `<=`, `>` and `>=` do.
///
/// [`semantics::compare`], except that two texts which read as temporal values
/// of one type compare by them (issue #378), two durations not at all, and that
/// a datetime too far out for a [`TemporalValue`], which is carried as text,
/// compares with one that is not.
pub(crate) fn compare(a: &Value, b: &Value) -> Comparison {
    match (a, b) {
        (Value::String(x), Value::String(y)) if x != y => {
            if classify_temporal(x).is_none() {
                return x.cmp(y).into();
            }
            match (read(x), read(y)) {
                (Some(l), Some(r)) if l.kind == r.kind => {
                    if l.kind == TemporalType::Duration {
                        Comparison::Unknown
                    } else {
                        key_of(&l, a).cmp(&key_of(&r, b)).into()
                    }
                }
                _ => x.cmp(y).into(),
            }
        }
        (Value::String(text), Value::Temporal(_)) => compare_far(text, b, false),
        (Value::Temporal(_), Value::String(text)) => compare_far(text, a, true),
        _ => semantics::compare(a, b),
    }
}

/// Compares text with a temporal value, or the value with it if `reversed`.
fn compare_far(text: &str, value: &Value, reversed: bool) -> Comparison {
    let Some(far) = read(text).filter(|dated| dated.beyond != 0) else {
        return Comparison::Unknown;
    };
    let order = match semantics::compare(&far.value, value) {
        Comparison::Less => Ordering::Less,
        Comparison::Equal => far.beyond.cmp(&0),
        Comparison::Greater => Ordering::Greater,
        other => return other,
    };
    Comparison::from(if reversed { order.reverse() } else { order })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    fn sorted(a: &str, b: &str) -> Ordering {
        encode_cypher_sort_key(&text(a)).cmp(&encode_cypher_sort_key(&text(b)))
    }

    #[test]
    fn text_that_names_an_instant_is_placed_by_it() {
        // 14:00Z and 10:00Z.
        let (late, early) = ("2020-01-01T09:00-05:00", "2020-01-01T10:00Z");
        assert_eq!(sorted(early, late), Ordering::Less);
        assert_eq!(compare(&text(early), &text(late)), Comparison::Less);
        // Text of one instant is still two values.
        assert_ne!(sorted("10:00Z", "11:00+01:00"), Ordering::Equal);
    }

    #[test]
    fn other_text_is_ordered_by_its_characters() {
        assert_eq!(sorted("10", "9"), Ordering::Less);
        assert_eq!(compare(&text("10"), &text("9")), Comparison::Less);
        assert_eq!(compare(&text("paris"), &text("p0")), Comparison::Greater);
        // Of two types.
        let (day, time) = (text("2020-01-01"), text("10:00"));
        assert_eq!(compare(&day, &time), Comparison::Greater);
    }

    #[test]
    fn duration_text_has_an_order_but_does_not_compare() {
        assert_eq!(sorted("P4D", "P30D"), Ordering::Less);
        assert_eq!(compare(&text("P4D"), &text("P30D")), Comparison::Unknown);
        assert_eq!(compare(&text("P4D"), &text("P4D")), Comparison::Equal);
    }

    /// Nested text is text, so `[a] < [b]` and `ORDER BY [a]` agree.
    #[test]
    fn nested_text_is_not_read() {
        let list = |s: &str| Value::List(vec![text(s)]);
        let (a, b) = (list("2020-01-01T09:00-05:00"), list("2020-01-01T10:00Z"));
        assert_eq!(compare(&a, &b), Comparison::Less);
        assert!(encode_cypher_sort_key(&a) < encode_cypher_sort_key(&b));
    }

    /// A date is not its text, and compares with none, but a datetime beyond
    /// 2262 exists only as text.
    #[test]
    fn text_compares_with_a_temporal_value_only_beyond_its_range() {
        let at =
            |nanos_since_epoch| Value::Temporal(TemporalValue::LocalDateTime { nanos_since_epoch });
        let near = text("1970-01-01T00:00:01");
        assert_eq!(compare(&near, &at(0)), Comparison::Unknown);
        let far = text("9999-12-31T23:59:59");
        for nanos in [0, i64::MAX] {
            assert_eq!(compare(&far, &at(nanos)), Comparison::Greater);
            assert_eq!(compare(&at(nanos), &far), Comparison::Less);
            assert!(encode_cypher_sort_key(&at(nanos)) < encode_cypher_sort_key(&far));
        }
        let ancient = text("0001-01-01T00:00:00");
        assert_eq!(compare(&ancient, &at(i64::MIN)), Comparison::Less);
        assert_eq!(compare(&ancient, &far), Comparison::Less);
    }
}
