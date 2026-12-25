// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Equality, equivalence, comparison, order and truth of [`Value`]s, as
//! openCypher defines them.
//!
//! The rules come from the openCypher 9 reference, chapter "Comparability,
//! equality, orderability and equivalence" (pp. 25-34), called OC9 below, and
//! from the TCK where the two differ. This module is their only implementation;
//! `check_source_patterns.py`, rule `value-key`, lists the copies still to be
//! replaced.
//!
//! | Function | Used for | Null and NaN |
//! |---|---|---|
//! | [`equals`] | `=`, `<>`, `IN`, simple `CASE` | null is unknown, NaN equals nothing |
//! | [`equality_key`] | UNIQUE and NODE KEY, a hash join on `=` | no key |
//! | [`equivalence_key`] | `DISTINCT`, grouping, `UNION`, window peers | each equals itself |
//! | [`compare`] | `<`, `<=`, `>`, `>=` | null is unknown, NaN is unordered |
//! | [`order_key`] | `ORDER BY`, `min`, `max` | NaN after every number, null last |
//! | [`truth`] | `WHERE`, `CASE WHEN`, `AND`, `OR`, `XOR`, `NOT` | null is unknown |
//!
//! # Laws
//!
//! For all values `a`, `b` and `c`:
//!
//! - `equals(a, b) == Some(true)` exactly when both have an equality key and
//!   the two are the same;
//! - an equality key is the equivalence key of the same value;
//! - `order_key(a) == order_key(b)` exactly when the equivalence keys agree;
//! - `equals(a, b) == Some(true)` exactly when [`compare`] gives
//!   [`Comparison::Equal`];
//! - when [`compare`] gives an order, the order keys have the same order.
//!
//! Keys are bytes, so each relation is transitive.
//!
//! # What counts as one value
//!
//! - Numbers compare by exact value: `1` is `1.0`, `0.0` is `-0.0`, and
//!   `2^53 + 1` is not the float `2^53`.
//! - Values of different kinds are never equal: `1` and `'1'`, a date and its
//!   text. Text is only text, whatever it looks like: `'10:00' + 'P1D'` joins
//!   two texts, and `'P30D' < 'P4D'`.
//! - Lists and maps compare member by member, at any depth. A map with a key
//!   the other lacks is not equal to it, whatever the key's value (TCK
//!   Comparison1 \[7\]).
//! - A node or a relationship is its identity, in either encoding
//!   ([`Value::entity_ref`]), and a path the sequence of the identities on it.
//! - A time with an offset and a datetime with a zone are their instant; a
//!   local one is never equal to a zoned one. `<` and `>` already compare
//!   instants (TCK Temporal7 \[3\], \[5\]), and OC9 makes `a = b` the same as
//!   `a <= b AND a >= b`.
//! - Durations are equal component by component: `P1D` is not `PT24H` (TCK
//!   Temporal7 \[6\]).
//! - Points are equal when their coordinate system and present coordinates
//!   are. A 2-D point carries `z: null`, which does not count.
//! - Bytes and the vector types are kinds of their own. A NaN component of a
//!   vector equals another, so that a vector equals itself.
//!
//! # What openCypher leaves open
//!
//! - Kinds it does not define are ordered between booleans and numbers: it
//!   forbids only a place after NaN. They follow in this order: temporal values
//!   (date, local time, time, local datetime, datetime, duration, interval),
//!   bytes, vectors, sparse vectors, binary vectors.
//! - Durations are ordered by average length (a month is 30.436875 days), then
//!   by components. `<` does not use that order: two durations are equal or
//!   incomparable.
//! - Maps compare as their entries sorted by key.
//!
//! # Datetimes no value can hold
//!
//! A [`TemporalValue`] counts nanoseconds in 64 bits, so a datetime outside
//! 1677 to 2262 is carried as text (see [`carried_instant`]). [`order_key`]
//! places such text among the datetimes, and [`compare`] compares it by its
//! instant with another and with a [`TemporalValue`] of its type, so that `<`
//! and `ORDER BY` agree on datetimes of any year (TCK WithOrderBy1 \[45\]).
//! With any other text it compares as text, where the last law above does not
//! hold. A text that only spells such a datetime cannot be told from one.

// Rust guideline compliant

use std::cmp::Ordering;
use std::collections::HashMap;

use arrow_schema::{DataType, TimeUnit};

use crate::datetime::{CarriedInstant, carried_instant};

use crate::value::EntityRef;
use crate::{Path, TemporalValue, Value, cmp_i64_f64, f64_to_exact_i64};

// ---------------------------------------------------------------------------
// Equality
// ---------------------------------------------------------------------------

/// Whether `a = b`; `None` when the answer is null.
///
/// A null anywhere makes the answer unknown unless some other member decides
/// it: `[1, null] = [2, null]` is false.
///
/// # Examples
/// ```
/// use uni_common::{Value, semantics::equals};
///
/// assert_eq!(equals(&Value::Int(1), &Value::Float(1.0)), Some(true));
/// assert_eq!(equals(&Value::Int(1), &Value::String("1".into())), Some(false));
/// assert_eq!(equals(&Value::Null, &Value::Null), None);
/// let nan = Value::Float(f64::NAN);
/// assert_eq!(equals(&nan, &nan), Some(false));
/// ```
#[must_use]
pub fn equals(a: &Value, b: &Value) -> Option<bool> {
    if a.is_null() || b.is_null() {
        return None;
    }
    match (a.entity_ref(), b.entity_ref()) {
        (Some(a), Some(b)) => return Some(a == b),
        (Some(_), None) | (None, Some(_)) => return Some(false),
        (None, None) => {}
    }
    match (a, b) {
        (Value::List(a), Value::List(b)) => {
            if a.len() != b.len() {
                return Some(false);
            }
            all_true(a.iter().zip(b).map(|(a, b)| equals(a, b)))
        }
        (Value::Map(a), Value::Map(b)) => {
            // Looked up, not sorted: a large map may be compared for every row.
            let points = is_point(a) && is_point(b);
            let counts = |v: &Value| !points || !v.is_null();
            if a.values().filter(|v| counts(v)).count() != b.values().filter(|v| counts(v)).count()
            {
                return Some(false);
            }
            all_true(a.iter().filter(|(_, v)| counts(v)).map(|(k, v)| {
                let other = b.get(k).filter(|w| counts(w));
                other.map_or(Some(false), |w| equals(v, w))
            }))
        }
        (Value::Bool(a), Value::Bool(b)) => Some(a == b),
        (Value::String(a), Value::String(b)) => Some(a == b),
        (Value::Int(a), Value::Int(b)) => Some(a == b),
        (Value::Float(a), Value::Float(b)) => Some(a == b),
        (Value::Int(i), Value::Float(f)) | (Value::Float(f), Value::Int(i)) => {
            Some(f64_to_exact_i64(*f) == Some(*i))
        }
        _ if std::mem::discriminant(a) != std::mem::discriminant(b) => Some(false),
        // The remaining kinds hold no null, so their keys decide.
        _ => Some(equality_key(a).is_some_and(|key| Some(key) == equality_key(b))),
    }
}

/// `AND` over `answers`, whatever their order.
fn all_true(answers: impl Iterator<Item = Option<bool>>) -> Option<bool> {
    let mut answer = Some(true);
    for one in answers {
        match one {
            Some(false) => return Some(false),
            None => answer = None,
            Some(true) => {}
        }
    }
    answer
}

/// Whether `map` is what `point(...)` builds.
fn is_point(map: &HashMap<String, Value>) -> bool {
    map.get("type").and_then(Value::as_str) == Some("Point")
        && map.get("crs").is_some_and(|crs| crs.as_str().is_some())
}

/// The entries of `map` sorted by key, without the null ones of a point.
fn entries(map: &HashMap<String, Value>, point: bool) -> Vec<(&str, &Value)> {
    let mut entries: Vec<_> = map
        .iter()
        .filter(|(_, v)| !(point && v.is_null()))
        .map(|(k, v)| (k.as_str(), v))
        .collect();
    entries.sort_unstable_by_key(|(k, _)| *k);
    entries
}

// ---------------------------------------------------------------------------
// Equality and equivalence keys
// ---------------------------------------------------------------------------

const TAG_NULL: u8 = 0;
const TAG_BOOL: u8 = 1;
const TAG_INT: u8 = 2;
const TAG_FLOAT: u8 = 3;
const TAG_STRING: u8 = 4;
const TAG_BYTES: u8 = 5;
const TAG_LIST: u8 = 6;
const TAG_MAP: u8 = 7;
const TAG_VERTEX: u8 = 8;
const TAG_EDGE: u8 = 9;
const TAG_TEMPORAL: u8 = 10;
const TAG_VECTOR: u8 = 11;
const TAG_SPARSE: u8 = 12;
const TAG_BITS: u8 = 13;
const TAG_PATH: u8 = 14;

/// The bytes two values share exactly when `=` holds between them.
///
/// `None` for a value that does not equal itself: null, NaN, or a list or map
/// that contains one. The bytes are for comparison in memory; they are not a
/// storage format.
///
/// # Examples
/// ```
/// use uni_common::{Value, semantics::equality_key};
///
/// assert_eq!(equality_key(&Value::Int(1)), equality_key(&Value::Float(1.0)));
/// assert_ne!(equality_key(&Value::Int(1)), equality_key(&Value::String("1".into())));
/// assert_eq!(equality_key(&Value::Float(f64::NAN)), None);
/// ```
#[must_use]
pub fn equality_key(value: &Value) -> Option<Vec<u8>> {
    let mut buf = Vec::with_capacity(16);
    push_key(value, &mut buf).then_some(buf)
}

/// The bytes two values share exactly when they are equivalent.
///
/// Equivalence is equality, except that null is equivalent to null and NaN to
/// NaN, also inside lists and maps (OC9 p. 31).
///
/// # Examples
/// ```
/// use uni_common::{Value, semantics::equivalence_key};
///
/// let list = |v: Value| Value::List(vec![v]);
/// assert_eq!(equivalence_key(&list(Value::Null)), equivalence_key(&list(Value::Null)));
/// assert_ne!(equivalence_key(&Value::Null), equivalence_key(&Value::Float(f64::NAN)));
/// ```
#[must_use]
pub fn equivalence_key(value: &Value) -> Vec<u8> {
    let mut buf = Vec::with_capacity(16);
    push_key(value, &mut buf);
    buf
}

/// Appends the [`equivalence_key`] of `value`; whether it is also its
/// [`equality_key`], that is, whether `value = value` is true.
///
/// A key ends where its encoding says, so the keys of several values can be
/// appended to one buffer: two buffers are the same exactly when the values
/// are equivalent one by one.
///
/// # Examples
/// ```
/// use uni_common::{Value, semantics::push_key};
///
/// let mut row = Vec::new();
/// assert!(push_key(&Value::Int(1), &mut row));
/// assert!(!push_key(&Value::Null, &mut row));
/// ```
pub fn push_key(value: &Value, buf: &mut Vec<u8>) -> bool {
    if let Some(entity) = value.entity_ref() {
        push_entity(entity, buf);
        return true;
    }
    match value {
        Value::Null => {
            buf.push(TAG_NULL);
            false
        }
        Value::Bool(b) => {
            buf.extend_from_slice(&[TAG_BOOL, u8::from(*b)]);
            true
        }
        Value::Int(i) => {
            buf.push(TAG_INT);
            buf.extend_from_slice(&i.to_le_bytes());
            true
        }
        // An integral float an `i64` holds exactly is that integer.
        Value::Float(f) => match f64_to_exact_i64(*f) {
            Some(i) => push_key(&Value::Int(i), buf),
            None => {
                buf.push(TAG_FLOAT);
                buf.extend_from_slice(&canonical_f64(*f).to_le_bytes());
                !f.is_nan()
            }
        },
        Value::String(s) => {
            push_bytes(TAG_STRING, s.as_bytes(), buf);
            true
        }
        Value::Bytes(b) => {
            push_bytes(TAG_BYTES, b, buf);
            true
        }
        Value::BinaryVector(b) => {
            push_bytes(TAG_BITS, b, buf);
            true
        }
        Value::List(items) => {
            buf.push(TAG_LIST);
            push_len(items.len(), buf);
            // Every member is encoded, also after one that equals nothing.
            let mut equal = true;
            for item in items {
                equal &= push_key(item, buf);
            }
            equal
        }
        Value::Map(map) => {
            let entries = entries(map, is_point(map));
            buf.push(TAG_MAP);
            push_len(entries.len(), buf);
            let mut equal = true;
            for (k, v) in entries {
                push_bytes(TAG_STRING, k.as_bytes(), buf);
                equal &= push_key(v, buf);
            }
            equal
        }
        Value::Vector(items) => {
            buf.push(TAG_VECTOR);
            push_f32s(items, buf);
            true
        }
        Value::SparseVector { indices, values } => {
            buf.push(TAG_SPARSE);
            push_len(indices.len(), buf);
            for i in indices {
                buf.extend_from_slice(&i.to_le_bytes());
            }
            push_f32s(values, buf);
            true
        }
        Value::Temporal(t) => {
            push_temporal(t, buf);
            true
        }
        Value::Path(path) => {
            buf.push(TAG_PATH);
            push_len(path.nodes.len() + path.edges.len(), buf);
            for entity in path_entities(path) {
                push_entity(entity, buf);
            }
            true
        }
        // Answered by `entity_ref` above.
        Value::Node(node) => {
            push_entity(EntityRef::Vertex(node.vid), buf);
            true
        }
        Value::Edge(edge) => {
            push_entity(EntityRef::Edge(edge.eid), buf);
            true
        }
    }
}

/// Appends the key of the text `text`, as [`push_key`] does of the value.
///
/// # Examples
/// ```
/// use uni_common::{Value, semantics::{equivalence_key, push_text_key}};
///
/// let mut key = Vec::new();
/// push_text_key("a", &mut key);
/// assert_eq!(key, equivalence_key(&Value::String("a".into())));
/// ```
pub fn push_text_key(text: &str, buf: &mut Vec<u8>) {
    push_bytes(TAG_STRING, text.as_bytes(), buf);
}

/// Appends the key of the node or relationship `entity`, as [`push_key`] does
/// of the value.
///
/// # Examples
/// ```
/// use uni_common::{core::id::Vid, semantics::push_entity_key, value::EntityRef};
///
/// let mut key = Vec::new();
/// push_entity_key(EntityRef::Vertex(Vid::new(7)), &mut key);
/// assert!(!key.is_empty());
/// ```
pub fn push_entity_key(entity: EntityRef, buf: &mut Vec<u8>) {
    push_entity(entity, buf);
}

fn push_entity(entity: EntityRef, buf: &mut Vec<u8>) {
    let (tag, id) = match entity {
        EntityRef::Vertex(vid) => (TAG_VERTEX, vid.as_u64()),
        EntityRef::Edge(eid) => (TAG_EDGE, eid.as_u64()),
    };
    buf.push(tag);
    buf.extend_from_slice(&id.to_le_bytes());
}

/// The nodes and relationships of `path` in alternation, from its start (OC9
/// p. 29).
fn path_entities(path: &Path) -> impl Iterator<Item = EntityRef> + '_ {
    let steps = path.nodes.len().max(path.edges.len());
    (0..steps).flat_map(|i| {
        let node = path.nodes.get(i).map(|n| EntityRef::Vertex(n.vid));
        let edge = path.edges.get(i).map(|e| EntityRef::Edge(e.eid));
        node.into_iter().chain(edge)
    })
}

fn push_len(len: usize, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&(len as u64).to_le_bytes());
}

fn push_bytes(tag: u8, bytes: &[u8], buf: &mut Vec<u8>) {
    buf.push(tag);
    push_len(bytes.len(), buf);
    buf.extend_from_slice(bytes);
}

fn push_f32s(items: &[f32], buf: &mut Vec<u8>) {
    push_len(items.len(), buf);
    for f in items {
        // One bit pattern for both zeros and one for every NaN.
        let canonical = match *f {
            // Matches -0.0 too.
            0.0 => 0.0,
            f if f.is_nan() => f32::NAN,
            f => f,
        };
        buf.extend_from_slice(&canonical.to_le_bytes());
    }
}

/// `f` with one bit pattern for both zeros and one for every NaN.
fn canonical_f64(f: f64) -> f64 {
    if f == 0.0 {
        0.0
    } else if f.is_nan() {
        f64::NAN
    } else {
        f
    }
}

const NANOS_PER_SECOND: i128 = 1_000_000_000;

/// Nanoseconds since midnight in UTC, which may lie outside a day.
fn utc_nanos(nanos_since_midnight: i64, offset_seconds: i32) -> i128 {
    i128::from(nanos_since_midnight) - i128::from(offset_seconds) * NANOS_PER_SECOND
}

fn push_temporal(t: &TemporalValue, buf: &mut Vec<u8>) {
    buf.push(TAG_TEMPORAL);
    match t {
        TemporalValue::Date { days_since_epoch } => {
            buf.push(0);
            buf.extend_from_slice(&days_since_epoch.to_le_bytes());
        }
        TemporalValue::LocalTime {
            nanos_since_midnight,
        } => {
            buf.push(1);
            buf.extend_from_slice(&nanos_since_midnight.to_le_bytes());
        }
        TemporalValue::Time {
            nanos_since_midnight,
            offset_seconds,
        } => {
            buf.push(2);
            let utc = utc_nanos(*nanos_since_midnight, *offset_seconds);
            buf.extend_from_slice(&utc.to_le_bytes());
        }
        TemporalValue::LocalDateTime { nanos_since_epoch } => {
            buf.push(3);
            buf.extend_from_slice(&nanos_since_epoch.to_le_bytes());
        }
        TemporalValue::DateTime {
            nanos_since_epoch, ..
        } => {
            buf.push(4);
            buf.extend_from_slice(&nanos_since_epoch.to_le_bytes());
        }
        TemporalValue::Duration {
            months,
            days,
            nanos,
        } => {
            buf.push(5);
            for part in [months, days, nanos] {
                buf.extend_from_slice(&part.to_le_bytes());
            }
        }
        TemporalValue::Btic { lo, hi, meta } => {
            buf.push(6);
            buf.extend_from_slice(&lo.to_le_bytes());
            buf.extend_from_slice(&hi.to_le_bytes());
            buf.extend_from_slice(&meta.to_le_bytes());
        }
    }
}

// ---------------------------------------------------------------------------
// Comparison
// ---------------------------------------------------------------------------

/// How two values compare under `<`, `<=`, `>` and `>=`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Comparison {
    /// The first value is less.
    Less,
    /// The values are equal.
    Equal,
    /// The first value is greater.
    Greater,
    /// Two numbers of which one is NaN: every operator is false (TCK
    /// Comparison2 \[5\]).
    Unordered,
    /// The values do not compare: every operator is null.
    Unknown,
}

impl Comparison {
    /// The answer of an operator that `holds` for some orders; `None` is null.
    ///
    /// # Examples
    /// ```
    /// use std::cmp::Ordering;
    /// use uni_common::semantics::Comparison;
    ///
    /// assert_eq!(Comparison::Equal.test(Ordering::is_le), Some(true));
    /// assert_eq!(Comparison::Unordered.test(Ordering::is_le), Some(false));
    /// assert_eq!(Comparison::Unknown.test(Ordering::is_le), None);
    /// ```
    #[must_use]
    pub fn test(self, holds: impl FnOnce(Ordering) -> bool) -> Option<bool> {
        match self {
            Comparison::Less => Some(holds(Ordering::Less)),
            Comparison::Equal => Some(holds(Ordering::Equal)),
            Comparison::Greater => Some(holds(Ordering::Greater)),
            Comparison::Unordered => Some(false),
            Comparison::Unknown => None,
        }
    }
}

impl From<Ordering> for Comparison {
    fn from(order: Ordering) -> Self {
        match order {
            Ordering::Less => Comparison::Less,
            Ordering::Equal => Comparison::Equal,
            Ordering::Greater => Comparison::Greater,
        }
    }
}

/// Compares `a` with `b` as `<`, `<=`, `>` and `>=` do.
///
/// Values of different kinds do not compare, except that numbers of both types
/// do. Lists compare in dictionary order; the first pair of members that is not
/// equal decides, so a null behind it does not matter: `[1, 2] >= [3, null]` is
/// false, and `[1, 2] >= [1, null]` is null (TCK Comparison2 \[4\]).
///
/// # Examples
/// ```
/// use uni_common::{Value, semantics::{Comparison, compare}};
///
/// assert_eq!(compare(&Value::Int(1), &Value::Float(1.5)), Comparison::Less);
/// assert_eq!(compare(&Value::Int(1), &Value::String("1".into())), Comparison::Unknown);
/// assert_eq!(compare(&Value::Int(1), &Value::Float(f64::NAN)), Comparison::Unordered);
/// ```
#[must_use]
pub fn compare(a: &Value, b: &Value) -> Comparison {
    if let (Some(a), Some(b)) = (a.entity_ref(), b.entity_ref()) {
        return compare_entities(a, b);
    }
    match (a, b) {
        (Value::Int(a), Value::Int(b)) => a.cmp(b).into(),
        (Value::Float(a), Value::Float(b)) => a
            .partial_cmp(b)
            .map_or(Comparison::Unordered, Comparison::from),
        (Value::Int(a), Value::Float(b)) => compare_mixed(*a, *b, false),
        (Value::Float(a), Value::Int(b)) => compare_mixed(*b, *a, true),
        (Value::Bool(a), Value::Bool(b)) => a.cmp(b).into(),
        (Value::String(a), Value::String(b)) => text_order(a, b).into(),
        (Value::List(a), Value::List(b)) => {
            first_difference(a.iter().zip(b).map(|(a, b)| compare(a, b)))
                .unwrap_or_else(|| a.len().cmp(&b.len()).into())
        }
        (Value::Map(a_map), Value::Map(b_map)) => {
            if a.entity_ref().is_some() || b.entity_ref().is_some() {
                return Comparison::Unknown;
            }
            let a = entries(a_map, is_point(a_map));
            let b = entries(b_map, is_point(b_map));
            // A map with a null entry compares with nothing (OC9 p. 28).
            if a.iter().chain(&b).any(|(_, v)| v.is_null()) {
                return Comparison::Unknown;
            }
            first_difference(a.iter().zip(&b).map(|((k, v), (l, w))| match k.cmp(l) {
                Ordering::Equal => compare(v, w),
                order => order.into(),
            }))
            .unwrap_or_else(|| a.len().cmp(&b.len()).into())
        }
        (Value::Path(a), Value::Path(b)) => {
            let (mut a, mut b) = (path_entities(a), path_entities(b));
            loop {
                match (a.next(), b.next()) {
                    (Some(a), Some(b)) => match compare_entities(a, b) {
                        Comparison::Equal => {}
                        other => return other,
                    },
                    (a, b) => return a.is_some().cmp(&b.is_some()).into(),
                }
            }
        }
        (Value::Temporal(a), Value::Temporal(b)) => compare_temporal(a, b),
        // One within the range of nanoseconds and one outside it, which are
        // never the same instant.
        (Value::Temporal(_), Value::String(_)) | (Value::String(_), Value::Temporal(_)) => {
            match (instant(a), instant(b)) {
                (Some(a), Some(b)) if a.zoned == b.zoned => a.nanos.cmp(&b.nanos).into(),
                _ => Comparison::Unknown,
            }
        }
        // No order is defined, but `a = b` means `a <= b AND a >= b`.
        _ if equals(a, b) == Some(true) => Comparison::Equal,
        _ => Comparison::Unknown,
    }
}

/// The order in which `<` and `>` see two texts: that of their characters.
///
/// Text that looks like a date is text (OC9 p. 28). Only two datetimes no value
/// can hold, which exist as text alone, compare by their instants.
///
/// # Examples
/// ```
/// use std::cmp::Ordering;
/// use uni_common::semantics::text_order;
///
/// assert_eq!(text_order("10", "9"), Ordering::Less);
/// // 19:00Z on the day before.
/// assert_eq!(text_order("1600-01-01T00:00Z", "1600-01-01T00:00+05:00"), Ordering::Greater);
/// ```
#[must_use]
pub fn text_order(a: &str, b: &str) -> Ordering {
    if a != b
        && let (Some(x), Some(y)) = (carried_instant(a), carried_instant(b))
        && x.zoned == y.zoned
    {
        // As equality is of the text, two spellings of one instant differ, in
        // the order `ORDER BY` gives them.
        return x.nanos.cmp(&y.nanos).then_with(|| a.cmp(b));
    }
    a.cmp(b)
}

/// The instant of a datetime, held by a value or carried as text.
fn instant(value: &Value) -> Option<CarriedInstant> {
    let (zoned, nanos) = match value {
        Value::String(text) => return carried_instant(text),
        Value::Temporal(TemporalValue::DateTime {
            nanos_since_epoch, ..
        }) => (true, *nanos_since_epoch),
        Value::Temporal(TemporalValue::LocalDateTime { nanos_since_epoch }) => {
            (false, *nanos_since_epoch)
        }
        _ => return None,
    };
    Some(CarriedInstant {
        zoned,
        nanos: nanos.into(),
    })
}

/// The first comparison that is not [`Comparison::Equal`].
fn first_difference(mut pairs: impl Iterator<Item = Comparison>) -> Option<Comparison> {
    pairs.find(|c| *c != Comparison::Equal)
}

fn compare_mixed(i: i64, f: f64, reversed: bool) -> Comparison {
    if f.is_nan() {
        return Comparison::Unordered;
    }
    let order = cmp_i64_f64(i, f);
    Comparison::from(if reversed { order.reverse() } else { order })
}

/// Nodes compare by identity, and so do relationships (OC9 p. 28).
fn compare_entities(a: EntityRef, b: EntityRef) -> Comparison {
    match (a, b) {
        (EntityRef::Vertex(a), EntityRef::Vertex(b)) => a.as_u64().cmp(&b.as_u64()).into(),
        (EntityRef::Edge(a), EntityRef::Edge(b)) => a.as_u64().cmp(&b.as_u64()).into(),
        (EntityRef::Vertex(_), EntityRef::Edge(_)) | (EntityRef::Edge(_), EntityRef::Vertex(_)) => {
            Comparison::Unknown
        }
    }
}

fn compare_temporal(a: &TemporalValue, b: &TemporalValue) -> Comparison {
    if a.temporal_type() != b.temporal_type() {
        return Comparison::Unknown;
    }
    let mut keys = (Vec::new(), Vec::new());
    order_temporal(a, &mut keys.0);
    order_temporal(b, &mut keys.1);
    match (keys.0.cmp(&keys.1), a) {
        (Ordering::Equal, _) => Comparison::Equal,
        (_, TemporalValue::Duration { .. }) => Comparison::Unknown,
        (order, _) => order.into(),
    }
}

// ---------------------------------------------------------------------------
// Order
// ---------------------------------------------------------------------------

/// The first byte of an order key: the kinds in ascending order (OC9 p. 31, TCK
/// ReturnOrderBy1 \[11\]).
mod rank {
    pub const MAP: u8 = 1;
    pub const NODE: u8 = 2;
    pub const RELATIONSHIP: u8 = 3;
    pub const LIST: u8 = 4;
    pub const PATH: u8 = 5;
    pub const STRING: u8 = 6;
    pub const BOOLEAN: u8 = 7;
    pub const TEMPORAL: u8 = 8;
    pub const BYTES: u8 = 9;
    pub const VECTOR: u8 = 10;
    pub const SPARSE_VECTOR: u8 = 11;
    pub const BINARY_VECTOR: u8 = 12;
    pub const NUMBER: u8 = 13;
    pub const NAN: u8 = 14;
    pub const NULL: u8 = 15;
}

/// Marks another member of a sequence; [`END`] sorts before it, so a shorter
/// sequence sorts before a longer one it begins.
const MEMBER: u8 = 1;
const END: u8 = 0;

/// The bytes whose order is the order of `ORDER BY`, `min` and `max`.
///
/// Two values have the same key exactly when they are equivalent. The keys of
/// several values can be concatenated to order rows by several columns.
///
/// # Examples
/// ```
/// use uni_common::{Value, semantics::order_key};
///
/// let list = |items: &[i64]| Value::List(items.iter().copied().map(Value::Int).collect());
/// assert!(order_key(&list(&[1])) < order_key(&list(&[1, 0])));
/// assert!(order_key(&list(&[9])) < order_key(&Value::String("a".into())));
/// assert!(order_key(&Value::Float(f64::NAN)) < order_key(&Value::Null));
/// ```
#[must_use]
pub fn order_key(value: &Value) -> Vec<u8> {
    let mut buf = Vec::with_capacity(32);
    push_order(value, &mut buf);
    buf
}

/// Appends the order key of `value`. No key is the beginning of another, so
/// members can follow each other without separators.
fn push_order(value: &Value, buf: &mut Vec<u8>) {
    if let Some(entity) = value.entity_ref() {
        order_entity(entity, buf);
        return;
    }
    match value {
        Value::Null => buf.push(rank::NULL),
        Value::Bool(b) => buf.extend_from_slice(&[rank::BOOLEAN, u8::from(*b)]),
        Value::Int(i) => {
            // The nearest float, then the distance from it: numbers of both
            // types interleave, and integers above 2^53 stay apart.
            let nearest = *i as f64;
            let distance = i128::from(*i) - nearest as i128;
            order_number(nearest, distance as i64, buf);
        }
        Value::Float(f) if f.is_nan() => buf.push(rank::NAN),
        Value::Float(f) => order_number(*f, 0, buf),
        Value::String(s) => {
            // A datetime no value can hold stands among the datetimes. In range
            // there is no text of one, so the instant alone tells them apart.
            if let Some(at) = carried_instant(s) {
                buf.push(rank::TEMPORAL);
                buf.push(if at.zoned { DATETIME } else { LOCAL_DATETIME });
                buf.extend_from_slice(&ordered_i128(at.nanos));
            } else {
                buf.push(rank::STRING);
            }
            order_bytes(s.as_bytes(), buf);
        }
        Value::Bytes(b) => {
            buf.push(rank::BYTES);
            order_bytes(b, buf);
        }
        Value::BinaryVector(b) => {
            buf.push(rank::BINARY_VECTOR);
            order_bytes(b, buf);
        }
        Value::List(items) => {
            buf.push(rank::LIST);
            for item in items {
                buf.push(MEMBER);
                push_order(item, buf);
            }
            buf.push(END);
        }
        Value::Map(map) => {
            buf.push(rank::MAP);
            for (k, v) in entries(map, is_point(map)) {
                buf.push(MEMBER);
                order_bytes(k.as_bytes(), buf);
                push_order(v, buf);
            }
            buf.push(END);
        }
        Value::Vector(items) => {
            buf.push(rank::VECTOR);
            order_f32s(items, buf);
        }
        Value::SparseVector { indices, values } => {
            buf.push(rank::SPARSE_VECTOR);
            for i in indices {
                buf.push(MEMBER);
                buf.extend_from_slice(&i.to_be_bytes());
            }
            buf.push(END);
            order_f32s(values, buf);
        }
        Value::Temporal(t) => {
            buf.push(rank::TEMPORAL);
            order_temporal(t, buf);
        }
        Value::Path(path) => {
            buf.push(rank::PATH);
            for entity in path_entities(path) {
                buf.push(MEMBER);
                order_entity(entity, buf);
            }
            buf.push(END);
        }
        // Answered by `entity_ref` above.
        Value::Node(node) => order_entity(EntityRef::Vertex(node.vid), buf),
        Value::Edge(edge) => order_entity(EntityRef::Edge(edge.eid), buf),
    }
}

fn order_entity(entity: EntityRef, buf: &mut Vec<u8>) {
    let (rank, id) = match entity {
        EntityRef::Vertex(vid) => (rank::NODE, vid.as_u64()),
        EntityRef::Edge(eid) => (rank::RELATIONSHIP, eid.as_u64()),
    };
    buf.push(rank);
    buf.extend_from_slice(&id.to_be_bytes());
}

fn order_number(nearest: f64, distance: i64, buf: &mut Vec<u8>) {
    buf.push(rank::NUMBER);
    buf.extend_from_slice(&ordered_f64(nearest));
    buf.extend_from_slice(&ordered_i64(distance));
}

fn order_f32s(items: &[f32], buf: &mut Vec<u8>) {
    for f in items {
        buf.push(MEMBER);
        buf.extend_from_slice(&ordered_f64(f64::from(*f)));
    }
    buf.push(END);
}

/// Bytes in dictionary order: a zero byte becomes `00 FF`, and `00 00` ends.
fn order_bytes(bytes: &[u8], buf: &mut Vec<u8>) {
    for &b in bytes {
        buf.push(b);
        if b == 0 {
            buf.push(0xFF);
        }
    }
    buf.extend_from_slice(&[0, 0]);
}

/// Big-endian bytes that sort as the floats do, NaN last.
fn ordered_f64(f: f64) -> [u8; 8] {
    const SIGN: u64 = 1 << 63;
    let bits = canonical_f64(f).to_bits();
    let ordered = if bits & SIGN == 0 { bits ^ SIGN } else { !bits };
    ordered.to_be_bytes()
}

/// Big-endian bytes that sort as the integers do.
fn ordered_i64(i: i64) -> [u8; 8] {
    (i.cast_unsigned() ^ (1 << 63)).to_be_bytes()
}

/// Big-endian bytes that sort as the integers do.
fn ordered_i128(i: i128) -> [u8; 16] {
    (i.cast_unsigned() ^ (1 << 127)).to_be_bytes()
}

/// The order keys of a `LOCAL DATETIME` and a `DATETIME` among the temporal
/// values; 128 bits of nanoseconds follow, so one carried as text fits between.
const LOCAL_DATETIME: u8 = 3;
const DATETIME: u8 = 4;

fn order_temporal(t: &TemporalValue, buf: &mut Vec<u8>) {
    /// 2 629 746 s, a twelfth of the average Gregorian year.
    const MONTH: i128 = 2_629_746 * NANOS_PER_SECOND;
    const DAY: i128 = 86_400 * NANOS_PER_SECOND;
    match t {
        TemporalValue::Date { days_since_epoch } => {
            buf.push(0);
            buf.extend_from_slice(&ordered_i64(i64::from(*days_since_epoch)));
        }
        TemporalValue::LocalTime {
            nanos_since_midnight,
        } => {
            buf.push(1);
            buf.extend_from_slice(&ordered_i64(*nanos_since_midnight));
        }
        TemporalValue::Time {
            nanos_since_midnight,
            offset_seconds,
        } => {
            buf.push(2);
            let utc = utc_nanos(*nanos_since_midnight, *offset_seconds);
            buf.extend_from_slice(&ordered_i128(utc));
        }
        TemporalValue::LocalDateTime { nanos_since_epoch } => {
            buf.push(LOCAL_DATETIME);
            buf.extend_from_slice(&ordered_i128((*nanos_since_epoch).into()));
        }
        TemporalValue::DateTime {
            nanos_since_epoch, ..
        } => {
            buf.push(DATETIME);
            buf.extend_from_slice(&ordered_i128((*nanos_since_epoch).into()));
        }
        TemporalValue::Duration {
            months,
            days,
            nanos,
        } => {
            buf.push(5);
            let length = i128::from(*months) * MONTH + i128::from(*days) * DAY + i128::from(*nanos);
            buf.extend_from_slice(&ordered_i128(length));
            // `P1D` and `PT24H` have one length and are not equivalent.
            for part in [months, days, nanos] {
                buf.extend_from_slice(&ordered_i64(*part));
            }
        }
        // As `uni_btic::Btic` orders intervals, also for invalid ones.
        TemporalValue::Btic { lo, hi, meta } => {
            buf.push(6);
            buf.extend_from_slice(&ordered_i64(*lo));
            buf.extend_from_slice(&ordered_i64(*hi));
            buf.extend_from_slice(&meta.to_be_bytes());
        }
    }
}

// ---------------------------------------------------------------------------
// Truth
// ---------------------------------------------------------------------------

/// A value that is neither a boolean nor null stood where a condition must.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("InvalidArgumentType: a condition must be a boolean, got {found}")]
pub struct NotBoolean {
    found: &'static str,
}

impl NotBoolean {
    /// The type of the value, as [`Value::type_name`] names it.
    #[must_use]
    pub fn found(&self) -> &'static str {
        self.found
    }
}

/// The truth of a condition; `None` is null.
///
/// # Errors
///
/// [`NotBoolean`] for any other value: openCypher has no conversion to a
/// boolean (TCK Boolean1 \[8\] to Boolean4 \[4\]).
///
/// # Examples
/// ```
/// use uni_common::{Value, semantics::truth};
///
/// assert_eq!(truth(&Value::Bool(true)), Ok(Some(true)));
/// assert_eq!(truth(&Value::Null), Ok(None));
/// assert!(truth(&Value::Int(1)).is_err());
/// ```
pub fn truth(value: &Value) -> Result<Option<bool>, NotBoolean> {
    match value {
        Value::Bool(b) => Ok(Some(*b)),
        Value::Null => Ok(None),
        other => Err(NotBoolean {
            found: other.type_name(),
        }),
    }
}

// ---------------------------------------------------------------------------
// Native keys
// ---------------------------------------------------------------------------

/// Column types whose native values can be their own key ([`key_domain`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyDomain {
    /// Booleans.
    Boolean,
    /// Integers of any width.
    Integer,
    /// Text.
    Text,
    /// Dates.
    Date,
    /// Times without an offset.
    LocalTime,
    /// Datetimes without a zone.
    LocalDateTime,
}

/// The domain of a column whose native values are the same exactly when
/// [`equals`] says so; `None` when a key must be built from the values.
///
/// Two columns of one domain and one type can be grouped, joined or compared
/// for equality natively. Two of one domain and different types can after a
/// cast that loses nothing. Values of two domains are never equal. A null cell
/// is still null: grouping keeps it as a group, and `=` matches it with
/// nothing.
///
/// Floats have no domain, for the two zeros and NaN, and neither does
/// `LargeBinary`: a value has several encodings, and the type also carries raw
/// bytes.
///
/// # Examples
/// ```
/// use arrow_schema::DataType;
/// use uni_common::semantics::key_domain;
///
/// assert_eq!(key_domain(&DataType::Int32), key_domain(&DataType::UInt64));
/// assert_eq!(key_domain(&DataType::Float64), None);
/// ```
#[must_use]
pub fn key_domain(data_type: &DataType) -> Option<KeyDomain> {
    match data_type {
        DataType::Boolean => Some(KeyDomain::Boolean),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => Some(KeyDomain::Integer),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Some(KeyDomain::Text),
        DataType::Date32 => Some(KeyDomain::Date),
        DataType::Time64(TimeUnit::Nanosecond) => Some(KeyDomain::LocalTime),
        DataType::Timestamp(TimeUnit::Nanosecond, None) => Some(KeyDomain::LocalDateTime),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
