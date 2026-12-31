// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The one conversion between Arrow cells and [`Value`]s, in each direction.
//!
//! A value crosses a boundary (a stored column, a batch between operators, a
//! plugin call, a result) as a typed Arrow column or as the bytes of
//! [`cypher_value_codec`] in a `LargeBinary` column. What a cell holds is said
//! by its type, by its field's marker and by the codec's tag: never by what
//! its bytes, its text or its keys look like. A cell that does not decode is
//! an error, and so is a value its column cannot hold; neither becomes a null,
//! a text or a default.
//!
//! [`cell_to_value`] reads and [`encode_column`] writes. Every other function
//! that turns one into the other calls them.
//!
//! # Examples
//!
//! ```
//! use arrow_schema::{DataType, Field};
//! use uni_common::Value;
//! use uni_common::arrow_value::{CellType, CrdtCodec, cell_to_value, encode_column};
//!
//! let field = Field::new("age", DataType::Int32, true);
//! let column = encode_column(&[Some(&Value::Int(41)), None], &field, CrdtCodec::NONE)?;
//! let cell = CellType::engine(&field, CrdtCodec::NONE);
//! assert_eq!(cell_to_value(&column, 0, cell)?, Value::Int(41));
//! assert_eq!(cell_to_value(&column, 1, cell)?, Value::Null);
//!
//! // Out of range is refused, not wrapped.
//! assert!(encode_column(&[Some(&Value::Int(3_000_000_000))], &field, CrdtCodec::NONE).is_err());
//! # Ok::<(), uni_common::UniError>(())
//! ```

// Rust guideline compliant

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType,
    DurationNanosecondType, DurationSecondType, Float16Type, Float32Type, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, IntervalDayTimeType, IntervalMonthDayNano,
    IntervalMonthDayNanoType, IntervalYearMonthType, Time32MillisecondType, Time32SecondType,
    Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray,
    GenericListArray, LargeBinaryArray, LargeStringArray, NullArray, OffsetSizeTrait,
    PrimitiveArray, StringArray, StringViewArray, StructArray, new_null_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{
    ArrowError, DataType as ArrowType, Field, FieldRef, Fields, IntervalUnit, TimeUnit,
};

use crate::api::error::UniError;
use crate::core::schema::{DataType, PointType, sparse_vector_struct_fields};
use crate::cypher_value_codec;
use crate::value::{Path, TemporalValue, Value};

/// Length of an encoded BTIC interval.
const BTIC_BYTES: i32 = 24;

/// How the cells of a `Binary` column, which hold CRDTs, are read and written.
///
/// Passed in, because the CRDT types live in a crate above this one.
#[derive(Clone, Copy, Debug)]
pub struct CrdtCodec {
    /// Decodes a stored CRDT.
    pub read: fn(&[u8]) -> Result<Value, UniError>,
    /// Encodes a CRDT property value for storage.
    pub write: fn(&Value) -> Result<Vec<u8>, UniError>,
}

impl CrdtCodec {
    /// Refuses every CRDT: for columns that hold none.
    pub const NONE: Self = Self {
        read: |_| Err(storage("a CRDT cell where none is expected")),
        write: |value| Err(refused(value, "a CRDT, which this column does not hold")),
    };
}

/// What the bytes of a `LargeBinary` cell are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Blob {
    /// A value in the encoding of [`cypher_value_codec`].
    Tagged,
    /// The bytes of a `Value::Bytes`, as they are.
    Raw,
}

impl Blob {
    fn of(field: &Field) -> Self {
        if is_raw_bytes(field) {
            Self::Raw
        } else {
            Self::Tagged
        }
    }
}

/// What a `Binary` cell holds.
#[derive(Clone, Copy, Debug)]
enum Binary {
    Bytes,
    Crdt(CrdtCodec),
}

/// What the cells of a column hold, where their Arrow type leaves it open.
///
/// There is no default: a caller has to say who wrote the column.
#[derive(Clone, Copy, Debug)]
pub struct CellType<'a> {
    /// The property type the schema declares, if the column is a property's.
    declared: Option<&'a DataType>,
    blob: Blob,
    /// Whether a `UInt64` is an identity, whose bits are kept, or a number.
    ids: bool,
    binary: Binary,
}

impl<'a> CellType<'a> {
    /// The cells of a column of `field` that the engine wrote.
    #[must_use]
    pub fn engine(field: &Field, crdt: CrdtCodec) -> Self {
        Self {
            declared: None,
            blob: Blob::of(field),
            ids: true,
            binary: Binary::Crdt(crdt),
        }
    }

    /// The cells of a stored column of a property declared as `declared`.
    #[must_use]
    pub fn declared(declared: &'a DataType, crdt: CrdtCodec) -> Self {
        Self {
            declared: Some(declared),
            blob: match declared {
                DataType::Bytes => Blob::Raw,
                _ => Blob::Tagged,
            },
            ids: true,
            binary: Binary::Crdt(crdt),
        }
    }

    /// The cells of an engine column of which only the array is in hand.
    ///
    /// Reads a `LargeBinary` as encoded values. A caller that has the field
    /// uses [`CellType::engine`], which knows raw bytes.
    #[must_use]
    pub fn tagged(crdt: CrdtCodec) -> Self {
        Self {
            declared: None,
            blob: Blob::Tagged,
            ids: true,
            binary: Binary::Crdt(crdt),
        }
    }

    /// The cells of a column passed to a plugin as an argument.
    ///
    /// Reads a `LargeBinary` as encoded values, a `Binary` as bytes and a
    /// `UInt64` as a number.
    #[must_use]
    pub fn argument() -> Self {
        Self {
            declared: None,
            blob: Blob::Tagged,
            ids: false,
            binary: Binary::Bytes,
        }
    }

    /// The cells of a column of `field` that a plugin wrote.
    ///
    /// Its `Binary` is bytes, and its `UInt64` a number unless `identity`.
    #[must_use]
    pub fn plugin(field: &Field, identity: bool) -> Self {
        Self {
            declared: None,
            blob: Blob::of(field),
            ids: identity,
            binary: Binary::Bytes,
        }
    }

    /// The same source's cells for the child `field` of a list or struct.
    fn child(self, field: &Field) -> CellType<'static> {
        CellType {
            declared: None,
            blob: Blob::of(field),
            ids: self.ids,
            binary: self.binary,
        }
    }
}

/// Whether `field` is marked as holding the bytes of `Value::Bytes` verbatim.
///
/// The marker is [`raw_bytes_field_metadata`]: `LargeBinary` transports both
/// those and encoded values, and nothing else tells them apart.
///
/// [`raw_bytes_field_metadata`]: crate::core::schema::raw_bytes_field_metadata
#[must_use]
pub fn is_raw_bytes(field: &Field) -> bool {
    field
        .metadata()
        .get("uni_raw_bytes")
        .is_some_and(|v| v == "true")
}

fn storage(message: impl Into<String>) -> UniError {
    UniError::Storage {
        message: message.into(),
        source: None,
    }
}

fn overflow(what: &str) -> UniError {
    storage(format!("{what} is outside the range of a value"))
}

/// The refusal of `value` by a column that holds `expected`.
fn refused(value: &Value, expected: impl std::fmt::Display) -> UniError {
    const SHOWN: usize = 60;
    let mut text = value.to_string();
    if let Some((cut, _)) = text.char_indices().nth(SHOWN) {
        text.truncate(cut);
        text.push_str("...");
    }
    UniError::Type {
        expected: format!("TypeError: expected {expected}"),
        actual: format!("{} {text}", value.type_name()),
    }
}

// ---------------------------------------------------------------------------
// Arrow to Value
// ---------------------------------------------------------------------------

/// The value in `row` of `array`, whose cells hold `cell`.
///
/// # Errors
///
/// A cell that does not decode, a number or time no [`Value`] can hold, an
/// Arrow type that has no value, and a list too long for the memory limit of
/// the running statement.
#[deny(clippy::wildcard_enum_match_arm)]
pub fn cell_to_value(array: &dyn Array, row: usize, cell: CellType<'_>) -> Result<Value, UniError> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    fn number<T: ArrowPrimitiveType>(array: &dyn Array, row: usize) -> T::Native {
        array.as_primitive::<T>().value(row)
    }
    let int = |i: i64| Ok(Value::Int(i));
    let text = |s: &str| Ok(Value::String(s.to_owned()));
    let unreadable = || {
        Err(storage(format!(
            "no value for a cell of Arrow type {}",
            array.data_type()
        )))
    };

    match array.data_type() {
        ArrowType::Null => Ok(Value::Null),
        ArrowType::Boolean => Ok(Value::Bool(array.as_boolean().value(row))),

        ArrowType::Int8 => int(number::<Int8Type>(array, row).into()),
        ArrowType::Int16 => int(number::<Int16Type>(array, row).into()),
        ArrowType::Int32 => int(number::<Int32Type>(array, row).into()),
        ArrowType::Int64 => int(number::<Int64Type>(array, row)),
        ArrowType::UInt8 => int(number::<UInt8Type>(array, row).into()),
        ArrowType::UInt16 => int(number::<UInt16Type>(array, row).into()),
        ArrowType::UInt32 => int(number::<UInt32Type>(array, row).into()),
        ArrowType::UInt64 => {
            let bits = number::<UInt64Type>(array, row);
            if cell.ids {
                Ok(Value::from_id_bits(bits))
            } else {
                int(i64::try_from(bits).map_err(|_| overflow(&format!("the integer {bits}")))?)
            }
        }
        ArrowType::Float16 => Ok(Value::Float(number::<Float16Type>(array, row).to_f64())),
        ArrowType::Float32 => Ok(Value::Float(number::<Float32Type>(array, row).into())),
        ArrowType::Float64 => Ok(Value::Float(number::<Float64Type>(array, row))),

        ArrowType::Utf8 => text(array.as_string::<i32>().value(row)),
        ArrowType::LargeUtf8 => text(array.as_string::<i64>().value(row)),
        ArrowType::Utf8View => text(array.as_string_view().value(row)),

        ArrowType::LargeBinary => {
            let bytes = array.as_binary::<i64>().value(row);
            match cell.blob {
                Blob::Raw => Ok(Value::Bytes(bytes.to_vec())),
                // What fills a deleted row of a column that admits no null.
                Blob::Tagged if bytes.is_empty() => Ok(Value::Null),
                Blob::Tagged => cypher_value_codec::decode(bytes),
            }
        }
        ArrowType::Binary => match cell.binary {
            Binary::Bytes => Ok(Value::Bytes(array.as_binary::<i32>().value(row).to_vec())),
            Binary::Crdt(crdt) => (crdt.read)(array.as_binary::<i32>().value(row)),
        },
        ArrowType::BinaryView => Ok(Value::Bytes(array.as_binary_view().value(row).to_vec())),
        ArrowType::FixedSizeBinary(size) => {
            let bytes = array.as_fixed_size_binary().value(row);
            if *size != BTIC_BYTES {
                return Ok(Value::Bytes(bytes.to_vec()));
            }
            let btic = uni_btic::encode::decode_slice(bytes)
                .map_err(|e| storage(format!("BTIC decode failed: {e}")))?;
            Ok(Value::Temporal(TemporalValue::Btic {
                lo: btic.lo(),
                hi: btic.hi(),
                meta: btic.meta(),
            }))
        }

        ArrowType::Date32 => Ok(date(number::<Date32Type>(array, row))),
        ArrowType::Date64 => {
            let days = number::<Date64Type>(array, row).div_euclid(86_400_000);
            Ok(date(i32::try_from(days).map_err(|_| overflow("a date"))?))
        }
        ArrowType::Timestamp(unit, zone) => {
            let (count, per_unit) = match unit {
                TimeUnit::Second => (number::<TimestampSecondType>(array, row), 1_000_000_000),
                TimeUnit::Millisecond => {
                    (number::<TimestampMillisecondType>(array, row), 1_000_000)
                }
                TimeUnit::Microsecond => (number::<TimestampMicrosecondType>(array, row), 1_000),
                TimeUnit::Nanosecond => (number::<TimestampNanosecondType>(array, row), 1),
            };
            let nanos = count
                .checked_mul(per_unit)
                .ok_or_else(|| overflow("a timestamp"))?;
            let zoned = matches!(cell.declared, Some(DataType::DateTime));
            instant(nanos, zone.as_deref(), zoned)
        }
        ArrowType::Time32(unit) => match unit {
            TimeUnit::Second => Ok(local_time(
                i64::from(number::<Time32SecondType>(array, row)) * 1_000_000_000,
            )),
            TimeUnit::Millisecond => Ok(local_time(
                i64::from(number::<Time32MillisecondType>(array, row)) * 1_000_000,
            )),
            TimeUnit::Microsecond | TimeUnit::Nanosecond => unreadable(),
        },
        ArrowType::Time64(unit) => {
            let nanos = match unit {
                TimeUnit::Microsecond => number::<Time64MicrosecondType>(array, row)
                    .checked_mul(1_000)
                    .ok_or_else(|| overflow("a time"))?,
                TimeUnit::Nanosecond => number::<Time64NanosecondType>(array, row),
                TimeUnit::Second | TimeUnit::Millisecond => return unreadable(),
            };
            // A TIME column of the layout before times kept their offset.
            Ok(if matches!(cell.declared, Some(DataType::Time)) {
                Value::Temporal(TemporalValue::Time {
                    nanos_since_midnight: nanos,
                    offset_seconds: 0,
                })
            } else {
                local_time(nanos)
            })
        }
        ArrowType::Duration(unit) => Ok(match unit {
            TimeUnit::Second => elapsed(number::<DurationSecondType>(array, row), 1),
            TimeUnit::Millisecond => elapsed(number::<DurationMillisecondType>(array, row), 1_000),
            TimeUnit::Microsecond => {
                elapsed(number::<DurationMicrosecondType>(array, row), 1_000_000)
            }
            TimeUnit::Nanosecond => {
                elapsed(number::<DurationNanosecondType>(array, row), 1_000_000_000)
            }
        }),
        ArrowType::Interval(unit) => Ok(match unit {
            IntervalUnit::YearMonth => {
                duration(number::<IntervalYearMonthType>(array, row).into(), 0, 0)
            }
            IntervalUnit::DayTime => {
                let v = number::<IntervalDayTimeType>(array, row);
                duration(0, v.days.into(), i64::from(v.milliseconds) * 1_000_000)
            }
            IntervalUnit::MonthDayNano => {
                let v = number::<IntervalMonthDayNanoType>(array, row);
                duration(v.months.into(), v.days.into(), v.nanoseconds)
            }
        }),

        ArrowType::FixedSizeList(item, size) => {
            let list = array.as_fixed_size_list();
            let start = list.value_offset(row) as usize;
            fixed_size_list(list, item, start..start + *size as usize, cell)
        }
        ArrowType::List(item) => variable_list(array.as_list::<i32>(), item, row, cell),
        ArrowType::LargeList(item) => variable_list(array.as_list::<i64>(), item, row, cell),
        ArrowType::Struct(fields) => struct_value(array.as_struct(), fields, row, cell),
        ArrowType::Map(_, _) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            let entries = map.entries();
            map_entries(
                entries,
                offsets[row] as usize..offsets[row + 1] as usize,
                cell,
            )
        }
        ArrowType::Dictionary(_, _) => {
            let dictionary = array.as_any_dictionary();
            let key = cell_to_value(dictionary.keys(), row, CellType::tagged(CrdtCodec::NONE))?;
            let key = key.as_u64().and_then(|k| usize::try_from(k).ok());
            cell_to_value(
                dictionary.values().as_ref(),
                key.ok_or_else(|| storage("a dictionary key that is no index"))?,
                cell,
            )
        }

        ArrowType::Decimal32(_, _)
        | ArrowType::Decimal64(_, _)
        | ArrowType::Decimal128(_, _)
        | ArrowType::Decimal256(_, _)
        | ArrowType::ListView(_)
        | ArrowType::LargeListView(_)
        | ArrowType::Union(_, _)
        | ArrowType::RunEndEncoded(_, _) => unreadable(),
    }
}

fn date(days_since_epoch: i32) -> Value {
    Value::Temporal(TemporalValue::Date { days_since_epoch })
}

fn local_time(nanos_since_midnight: i64) -> Value {
    Value::Temporal(TemporalValue::LocalTime {
        nanos_since_midnight,
    })
}

fn duration(months: i64, days: i64, nanos: i64) -> Value {
    Value::Temporal(TemporalValue::Duration {
        months,
        days,
        nanos,
    })
}

/// The duration of `count` units, of which a second has `per_second`.
///
/// A time that passed is so many nanoseconds, never days, which have no fixed
/// length; only one of centuries, too long for 64 bits of them, has both.
fn elapsed(count: i64, per_second: i64) -> Value {
    let nanos_per_unit = 1_000_000_000 / per_second;
    if let Some(nanos) = count.checked_mul(nanos_per_unit) {
        return duration(0, 0, nanos);
    }
    let per_day = per_second * 86_400;
    duration(0, count / per_day, (count % per_day) * nanos_per_unit)
}

/// The date and time of a timestamp in `zone`.
///
/// `zoned` when the column is declared `DATETIME`, whose layout before zones
/// were kept was a timestamp.
fn instant(nanos: i64, zone: Option<&str>, zoned: bool) -> Result<Value, UniError> {
    let Some(zone) = zone else {
        return Ok(Value::Temporal(if zoned {
            TemporalValue::DateTime {
                nanos_since_epoch: nanos,
                offset_seconds: 0,
                timezone_name: None,
            }
        } else {
            TemporalValue::LocalDateTime {
                nanos_since_epoch: nanos,
            }
        }));
    };
    let (offset_seconds, timezone_name) = if matches!(zone, "UTC" | "Z") {
        // The zone of every timestamp column of the engine: how it holds an
        // instant, and nothing the value had said. In the old layout of a
        // `DATETIME` it is all there is.
        (0, zoned.then(|| zone.to_owned()))
    } else {
        zone_offset(zone, nanos)?
    };
    Ok(Value::Temporal(TemporalValue::DateTime {
        nanos_since_epoch: nanos,
        offset_seconds,
        timezone_name,
    }))
}

/// The offset of `zone` at an instant, and its name if it is more than one.
fn zone_offset(zone: &str, nanos: i64) -> Result<(i32, Option<String>), UniError> {
    use chrono::{Offset, TimeZone};

    if let Ok(offset) = zone.parse::<chrono::FixedOffset>() {
        return Ok((offset.local_minus_utc(), None));
    }
    let named: chrono_tz::Tz = zone
        .parse()
        .map_err(|_| storage(format!("a timestamp in the unknown time zone '{zone}'")))?;
    let at = chrono::DateTime::from_timestamp_nanos(nanos).naive_utc();
    let offset = named.offset_from_utc_datetime(&at).fix().local_minus_utc();
    Ok((offset, Some(zone.to_owned())))
}

/// The values of `rows` of `items`, the child of a list.
fn list_items(
    items: &dyn Array,
    rows: std::ops::Range<usize>,
    cell: CellType<'_>,
) -> Result<Vec<Value>, UniError> {
    /// Shorter lists are not worth asking about.
    const LONG: usize = 4096;
    if rows.len() > LONG && crate::statement_limits::current().is_some() {
        crate::statement_limits::reserve_elements(rows.len(), size_of::<Value>())?;
    }
    rows.map(|i| cell_to_value(items, i, cell)).collect()
}

/// A list of fixed length: a vector, a binary vector, or a list.
fn fixed_size_list(
    list: &FixedSizeListArray,
    item: &Field,
    rows: std::ops::Range<usize>,
    cell: CellType<'_>,
) -> Result<Value, UniError> {
    /// The numbers of a vector, which has no null among them.
    fn dense<T: ArrowPrimitiveType>(
        items: &PrimitiveArray<T>,
        rows: std::ops::Range<usize>,
    ) -> Result<Vec<T::Native>, UniError> {
        if items.null_count() > 0 && rows.clone().any(|i| items.is_null(i)) {
            return Err(storage("a vector with a null among its numbers"));
        }
        Ok(items.values()[rows].to_vec())
    }
    let items = list.values();
    if let Some(floats) = items.as_primitive_opt::<Float32Type>() {
        return Ok(Value::Vector(dense(floats, rows)?));
    }
    if let Some(bytes) = items.as_primitive_opt::<UInt8Type>() {
        return Ok(Value::BinaryVector(dense(bytes, rows)?));
    }
    Ok(Value::List(list_items(items, rows, cell.child(item))?))
}

/// A list, or the map stored as a list of its entries.
fn variable_list<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    item: &Field,
    row: usize,
    cell: CellType<'_>,
) -> Result<Value, UniError> {
    let offsets = list.value_offsets();
    let rows = offsets[row].as_usize()..offsets[row + 1].as_usize();
    let items = list.values();
    if map_entry_fields(item.data_type()).is_some() {
        return map_entries(items.as_struct(), rows, cell);
    }
    Ok(Value::List(list_items(items, rows, cell.child(item))?))
}

/// The field of the elements of a column of lists.
///
/// `None` for every other type. A stored map has the type of a list of its
/// entries, but is no list.
///
/// # Examples
///
/// ```
/// use arrow_schema::{DataType, Field};
/// use uni_common::arrow_value::list_element;
///
/// let numbers = DataType::new_list(DataType::Int64, true);
/// assert_eq!(list_element(&numbers).unwrap().data_type(), &DataType::Int64);
/// let key = Field::new("key", DataType::Utf8, false);
/// let value = Field::new("value", DataType::Int64, true);
/// let map = DataType::new_list(DataType::Struct(vec![key, value].into()), true);
/// assert!(list_element(&map).is_none());
/// assert!(list_element(&DataType::Int64).is_none());
/// ```
#[must_use]
pub fn list_element(t: &ArrowType) -> Option<&FieldRef> {
    match t {
        ArrowType::List(item) | ArrowType::LargeList(item)
            if map_entry_fields(item.data_type()).is_none() =>
        {
            Some(item)
        }
        _ => None,
    }
}

/// The key and value fields, if `item` is the entry of a stored map.
fn map_entry_fields(item: &ArrowType) -> Option<(&Field, &Field)> {
    let ArrowType::Struct(fields) = item else {
        return None;
    };
    match fields.iter().as_slice() {
        [key, value]
            if key.name() == "key"
                && value.name() == "value"
                && matches!(
                    key.data_type(),
                    ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View
                ) =>
        {
            Some((key, value))
        }
        _ => None,
    }
}

/// The map whose entries are `rows` of `entries`, keys first.
fn map_entries(
    entries: &StructArray,
    rows: std::ops::Range<usize>,
    cell: CellType<'_>,
) -> Result<Value, UniError> {
    let (keys, values) = (entries.column(0), entries.column(1));
    let value_cell = cell.child(&entries.fields()[1]);
    let mut map = HashMap::with_capacity(rows.len());
    for i in rows {
        match cell_to_value(keys, i, cell.child(&entries.fields()[0]))? {
            Value::String(key) => {
                map.insert(key, cell_to_value(values, i, value_cell)?);
            }
            other => return Err(refused(&other, "text as the key of a map")),
        }
    }
    Ok(Value::Map(map))
}

/// What the fields of a struct column make up.
#[derive(Clone, Copy, Debug)]
enum Layout {
    DateTime,
    Time,
    Sparse,
    Point(PointType),
    /// A node, a relationship, a path, or a plain record.
    Record,
}

impl Layout {
    fn of(fields: &Fields) -> Self {
        use ArrowType::{Float64, Int32, Int64, Time64, Timestamp, Utf8};

        // Compared by name and type: these run once per cell.
        let is = |i: usize, name: &str| fields[i].name() == name;
        let floats = |n: usize| fields[..n].iter().all(|f| *f.data_type() == Float64);
        match fields.len() {
            3 if is(0, "nanos_since_epoch")
                && is(1, "offset_seconds")
                && is(2, "timezone_name")
                && matches!(
                    fields[0].data_type(),
                    Timestamp(TimeUnit::Nanosecond, _) | Int64
                )
                && *fields[1].data_type() == Int32
                && *fields[2].data_type() == Utf8 =>
            {
                Self::DateTime
            }
            2 if is(0, "nanos_since_midnight")
                && is(1, "offset_seconds")
                && matches!(fields[0].data_type(), Time64(TimeUnit::Nanosecond) | Int64)
                && *fields[1].data_type() == Int32 =>
            {
                Self::Time
            }
            2 if is(0, "indices")
                && is(1, "values")
                && *fields == sparse_vector_struct_fields() =>
            {
                Self::Sparse
            }
            3 if is(2, "crs") && *fields[2].data_type() == Utf8 && floats(2) => {
                if is(0, "latitude") && is(1, "longitude") {
                    Self::Point(PointType::Geographic)
                } else if is(0, "x") && is(1, "y") {
                    Self::Point(PointType::Cartesian2D)
                } else {
                    Self::Record
                }
            }
            4 if is(0, "x")
                && is(1, "y")
                && is(2, "z")
                && is(3, "crs")
                && *fields[3].data_type() == Utf8
                && floats(3) =>
            {
                Self::Point(PointType::Cartesian3D)
            }
            _ => Self::Record,
        }
    }
}

/// The coordinates of a point of this kind, and its default `crs`.
pub(crate) fn point_keys(kind: PointType) -> (&'static [&'static str], &'static str) {
    match kind {
        PointType::Geographic => (&["latitude", "longitude"], "WGS84"),
        PointType::Cartesian2D => (&["x", "y"], "cartesian"),
        PointType::Cartesian3D => (&["x", "y", "z"], "cartesian-3d"),
    }
}

/// The map `point(...)` builds.
pub(crate) fn point_map(keys: &[&str], coordinates: &[f64], crs: &str) -> Value {
    let text = |s: &str| Value::String(s.to_owned());
    let mut point = HashMap::with_capacity(keys.len() + 2);
    point.insert("type".to_owned(), text("Point"));
    point.insert("crs".to_owned(), text(crs));
    for (key, coordinate) in keys.iter().zip(coordinates) {
        point.insert((*key).to_owned(), Value::Float(*coordinate));
    }
    Value::Map(point)
}

/// The value of a struct cell.
fn struct_value(
    cells: &StructArray,
    fields: &Fields,
    row: usize,
    cell: CellType<'_>,
) -> Result<Value, UniError> {
    let nanos = || {
        let column = cells.column(0);
        column.is_valid(row).then(|| match column.data_type() {
            ArrowType::Timestamp(_, _) => {
                column.as_primitive::<TimestampNanosecondType>().value(row)
            }
            ArrowType::Time64(_) => column.as_primitive::<Time64NanosecondType>().value(row),
            _ => column.as_primitive::<Int64Type>().value(row),
        })
    };
    let offset = || {
        let column = cells.column(1);
        column
            .is_valid(row)
            .then(|| column.as_primitive::<Int32Type>().value(row))
    };
    match Layout::of(fields) {
        // Without an offset the time is a local one.
        Layout::DateTime => Ok(nanos().map_or(Value::Null, |nanos_since_epoch| {
            Value::Temporal(match offset() {
                Some(offset_seconds) => TemporalValue::DateTime {
                    nanos_since_epoch,
                    offset_seconds,
                    timezone_name: {
                        let names = cells.column(2).as_string::<i32>();
                        names.is_valid(row).then(|| names.value(row).to_owned())
                    },
                },
                None => TemporalValue::LocalDateTime { nanos_since_epoch },
            })
        })),
        Layout::Time => Ok(nanos().map_or(Value::Null, |nanos_since_midnight| {
            Value::Temporal(match offset() {
                Some(offset_seconds) => TemporalValue::Time {
                    nanos_since_midnight,
                    offset_seconds,
                },
                None => TemporalValue::LocalTime {
                    nanos_since_midnight,
                },
            })
        })),
        Layout::Sparse => {
            let part = |i: usize| {
                let lists = cells.column(i).as_list::<i32>();
                let offsets = lists.value_offsets();
                (
                    lists.values(),
                    offsets[row] as usize..offsets[row + 1] as usize,
                )
            };
            let (indices, at) = part(0);
            let (values, held) = part(1);
            Ok(Value::SparseVector {
                indices: indices.as_primitive::<UInt32Type>().values()[at].to_vec(),
                values: values.as_primitive::<Float32Type>().values()[held].to_vec(),
            })
        }
        Layout::Point(kind) => {
            let (keys, default_crs) = point_keys(kind);
            let crs = cells.column(keys.len()).as_string::<i32>();
            let crs = if crs.is_valid(row) {
                crs.value(row)
            } else {
                default_crs
            };
            let mut coordinates = Vec::with_capacity(keys.len());
            for (i, key) in keys.iter().enumerate() {
                let column = cells.column(i).as_primitive::<Float64Type>();
                if column.is_null(row) {
                    return Err(storage(format!("a point without its '{key}'")));
                }
                coordinates.push(column.value(row));
            }
            Ok(point_map(keys, &coordinates, crs))
        }
        // Only the engine lays an element out as a struct.
        Layout::Record if cell.ids && is_path_layout(fields) => {
            path_value(cells, fields, row, cell)
        }
        Layout::Record => {
            let mut map = HashMap::with_capacity(fields.len());
            for (field, child) in fields.iter().zip(cells.columns()) {
                map.insert(
                    field.name().clone(),
                    cell_to_value(child, row, cell.child(field))?,
                );
            }
            Ok(if cell.ids {
                element_of_struct(map)
            } else {
                Value::Map(map)
            })
        }
    }
}

/// The node or relationship the fields of a struct column describe, or the map
/// of them.
///
/// Only for the fields of an Arrow struct: the query layer builds no other
/// struct with an element's identity fields, and encodes a user's map that
/// spells them as an encoded value.
fn element_of_struct(map: HashMap<String, Value>) -> Value {
    // An element an `OPTIONAL MATCH` did not bind: its fields are all null.
    if ["_vid", "_eid"]
        .iter()
        .any(|id| map.get(*id).is_some_and(Value::is_null))
    {
        return Value::Null;
    }
    Value::Map(map).canonical_entity()
}

/// Whether these are the fields of a path: its nodes and its relationships,
/// each a list of the elements' own structs.
#[must_use]
pub fn is_path_layout(fields: &Fields) -> bool {
    let holds = |field: &Field, name: &str, id: &str| {
        field.name() == name
            && matches!(field.data_type(), ArrowType::List(item)
                if matches!(item.data_type(), ArrowType::Struct(parts) if parts.find(id).is_some()))
    };
    matches!(fields.iter().as_slice(), [nodes, relationships]
        if holds(nodes, "nodes", "_vid") && holds(relationships, "relationships", "_eid"))
}

/// Whether a column of `t` holds nodes, relationships or paths, or lists of
/// them, each as the struct the engine lays it out in.
///
/// Such a column has no number of a user's: every `UInt64` in it is an id,
/// and the properties of an element are an encoded value. A struct with any
/// other field, or without one of these, is a record.
///
/// # Examples
///
/// ```
/// use arrow_schema::{DataType, Field};
/// use uni_common::arrow_value::is_element_type;
///
/// let id = Field::new("_vid", DataType::UInt64, false);
/// let labels = Field::new_list("_labels", Field::new_list_field(DataType::Utf8, true), true);
/// let properties = Field::new("properties", DataType::LargeBinary, true);
/// let node = vec![id.clone(), labels, properties];
/// assert!(is_element_type(&DataType::Struct(node.into())));
/// assert!(!is_element_type(&DataType::Struct(vec![id].into())));
/// assert!(!is_element_type(&DataType::UInt64));
/// ```
#[must_use]
pub fn is_element_type(t: &ArrowType) -> bool {
    const NODE: [&str; 3] = ["_vid", "_labels", "properties"];
    const RELATIONSHIP: [&str; 5] = ["_eid", "_type_name", "_src", "_dst", "properties"];
    let fields = match t {
        ArrowType::List(item) | ArrowType::LargeList(item) => {
            return is_element_type(item.data_type());
        }
        ArrowType::Struct(fields) => fields,
        _ => return false,
    };
    if is_path_layout(fields) {
        return fields.iter().all(|part| is_element_type(part.data_type()));
    }
    let named = |names: &[&str]| fields.iter().map(|f| f.name()).eq(names);
    (named(&NODE) || named(&RELATIONSHIP))
        && fields.iter().all(|field| match field.name().as_str() {
            "_labels" => matches!(field.data_type(), ArrowType::List(_)),
            "_type_name" => *field.data_type() == ArrowType::Utf8,
            "properties" => *field.data_type() == ArrowType::LargeBinary,
            _ => *field.data_type() == ArrowType::UInt64,
        })
}

/// The path of a struct cell whose fields are those [`is_path_layout`] tells.
fn path_value(
    cells: &StructArray,
    fields: &Fields,
    row: usize,
    cell: CellType<'_>,
) -> Result<Value, UniError> {
    fn elements<T: for<'v> TryFrom<&'v Value, Error = UniError>>(
        list: &Value,
    ) -> Result<Vec<T>, UniError> {
        list.as_array().map_or(Ok(Vec::new()), |items| {
            items.iter().map(T::try_from).collect()
        })
    }
    let part = |i: usize| cell_to_value(cells.column(i), row, cell.child(&fields[i]));
    Ok(Value::Path(Path {
        nodes: elements(&part(0)?)?,
        edges: elements(&part(1)?)?,
    }))
}

// ---------------------------------------------------------------------------
// Value to Arrow
// ---------------------------------------------------------------------------

/// The column of `field` that holds `cells`, of which `None` is a null.
///
/// The inverse of [`cell_to_value`]: a value reads back as the
/// [`declared_form`] of what was written. Writes the bytes of every stored
/// column too, so the layout of a type is decided here alone.
///
/// Nulls are written whatever the field says; the batch the column goes into
/// refuses them where the field does.
///
/// # Errors
///
/// [`UniError::Type`] with the first value `field` cannot hold, and an error
/// for a type no value is stored as.
///
/// [`declared_form`]: DataType::declared_form
#[deny(clippy::wildcard_enum_match_arm)]
pub fn encode_column(
    cells: &[Option<&Value>],
    field: &Field,
    crdt: CrdtCodec,
) -> Result<ArrayRef, UniError> {
    let data_type = field.data_type();
    let column: ArrayRef = match data_type {
        ArrowType::Null => {
            if let Some(value) = values(cells).next() {
                return Err(refused(value, "null"));
            }
            Arc::new(NullArray::new(cells.len()))
        }
        ArrowType::Boolean => Arc::new(collect::<_, BooleanArray>(
            cells,
            "a boolean",
            Value::as_bool,
        )?),
        ArrowType::Int8 => integers::<Int8Type>(cells, "an integer of 8 bits")?,
        ArrowType::Int16 => integers::<Int16Type>(cells, "an integer of 16 bits")?,
        ArrowType::Int32 => integers::<Int32Type>(cells, "an integer of 32 bits")?,
        ArrowType::Int64 => integers::<Int64Type>(cells, "an integer")?,
        ArrowType::UInt8 => integers::<UInt8Type>(cells, "an integer of 8 bits, unsigned")?,
        ArrowType::UInt16 => integers::<UInt16Type>(cells, "an integer of 16 bits, unsigned")?,
        ArrowType::UInt32 => integers::<UInt32Type>(cells, "an integer of 32 bits, unsigned")?,
        ArrowType::UInt64 => primitives::<UInt64Type>(cells, "an id", Value::as_id_bits)?,
        ArrowType::Float32 => {
            primitives::<Float32Type>(cells, "a 32-bit float", |v| v.as_f64().and_then(narrowed))?
        }
        ArrowType::Float64 => primitives::<Float64Type>(cells, "a float", Value::as_f64)?,

        ArrowType::Utf8 => Arc::new(collect::<_, StringArray>(cells, "a string", Value::as_str)?),
        ArrowType::LargeUtf8 => Arc::new(collect::<_, LargeStringArray>(
            cells,
            "a string",
            Value::as_str,
        )?),
        ArrowType::Utf8View => Arc::new(collect::<_, StringViewArray>(
            cells,
            "a string",
            Value::as_str,
        )?),

        ArrowType::LargeBinary if is_raw_bytes(field) => {
            Arc::new(collect::<_, LargeBinaryArray>(cells, "bytes", as_bytes)?)
        }
        ArrowType::LargeBinary => Arc::new(tagged(cells)),
        ArrowType::Binary => {
            let encoded = cells
                .iter()
                .map(|cell| present(*cell).map(crdt.write).transpose())
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(BinaryArray::from_iter(encoded))
        }
        ArrowType::FixedSizeBinary(size) => fixed_size_binary(cells, *size)?,

        ArrowType::Date32 => primitives::<Date32Type>(cells, "a date", date_days)?,
        ArrowType::Timestamp(unit, zone) => timestamps(cells, *unit, zone.as_ref())?,
        ArrowType::Time64(TimeUnit::Nanosecond) => {
            primitives::<Time64NanosecondType>(cells, "a local time", local_time_nanos)?
        }
        ArrowType::Interval(IntervalUnit::MonthDayNano) => {
            primitives::<IntervalMonthDayNanoType>(cells, "a duration of 32-bit parts", |v| {
                let Value::Temporal(TemporalValue::Duration {
                    months,
                    days,
                    nanos,
                }) = v
                else {
                    return None;
                };
                Some(IntervalMonthDayNano::new(
                    i32::try_from(*months).ok()?,
                    i32::try_from(*days).ok()?,
                    *nanos,
                ))
            })?
        }

        ArrowType::FixedSizeList(item, size) => fixed_size_lists(cells, item, *size, crdt)?,
        ArrowType::List(item) => lists::<i32>(cells, item, crdt)?,
        ArrowType::LargeList(item) => lists::<i64>(cells, item, crdt)?,
        ArrowType::Struct(fields) => structs(cells, fields, crdt)?,

        // Read from plugins and from DataFusion; no column of these is made
        // of values.
        ArrowType::Float16
        | ArrowType::BinaryView
        | ArrowType::Date64
        | ArrowType::Time32(_)
        | ArrowType::Time64(_)
        | ArrowType::Duration(_)
        | ArrowType::Interval(_)
        | ArrowType::Map(_, _)
        | ArrowType::Dictionary(_, _)
        | ArrowType::Decimal32(_, _)
        | ArrowType::Decimal64(_, _)
        | ArrowType::Decimal128(_, _)
        | ArrowType::Decimal256(_, _)
        | ArrowType::ListView(_)
        | ArrowType::LargeListView(_)
        | ArrowType::Union(_, _)
        | ArrowType::RunEndEncoded(_, _) => {
            if let Some(value) = values(cells).next() {
                return Err(refused(
                    value,
                    format!("a value for Arrow type {data_type}"),
                ));
            }
            new_null_array(data_type, cells.len())
        }
    };
    Ok(column)
}

/// The cell's value, unless it is a null.
fn present(cell: Option<&Value>) -> Option<&Value> {
    cell.filter(|v| !v.is_null())
}

/// The values of `cells` that are no nulls.
fn values<'c>(cells: &'c [Option<&'c Value>]) -> impl Iterator<Item = &'c Value> {
    cells.iter().filter_map(|c| present(*c))
}

/// Collects what `read` finds in each cell; a value it finds nothing in is
/// refused.
fn collect<'v, T, C: FromIterator<Option<T>>>(
    cells: &[Option<&'v Value>],
    expected: &str,
    read: impl Fn(&'v Value) -> Option<T>,
) -> Result<C, UniError> {
    cells
        .iter()
        .map(|cell| match present(*cell) {
            None => Ok(None),
            Some(value) => read(value)
                .map(Some)
                .ok_or_else(|| refused(value, expected)),
        })
        .collect()
}

fn primitives<T: ArrowPrimitiveType>(
    cells: &[Option<&Value>],
    expected: &str,
    read: impl Fn(&Value) -> Option<T::Native>,
) -> Result<ArrayRef, UniError> {
    let mut builder = arrow_array::builder::PrimitiveBuilder::<T>::with_capacity(cells.len());
    for cell in cells {
        match present(*cell) {
            None => builder.append_null(),
            Some(value) => {
                builder.append_value(read(value).ok_or_else(|| refused(value, expected))?);
            }
        }
    }
    Ok(Arc::new(builder.finish()))
}

fn integers<T: ArrowPrimitiveType>(
    cells: &[Option<&Value>],
    expected: &str,
) -> Result<ArrayRef, UniError>
where
    T::Native: TryFrom<i64>,
{
    primitives::<T>(cells, expected, |v| T::Native::try_from(v.as_i64()?).ok())
}

/// `number` in 32 bits, unless only an infinity is near it.
pub(crate) fn narrowed(number: f64) -> Option<f32> {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "rounding is what the type means"
    )]
    let narrow = number as f32;
    (narrow.is_finite() || !number.is_finite()).then_some(narrow)
}

fn as_bytes(value: &Value) -> Option<&[u8]> {
    match value {
        Value::Bytes(bytes) => Some(bytes),
        _ => None,
    }
}

/// The days since the epoch of a value a date column can hold.
///
/// A number is no date. One that an earlier release recorded is made a date by
/// [`DataType::recorded_form`] before a column is built of it.
fn date_days(value: &Value) -> Option<i32> {
    match value {
        Value::Temporal(TemporalValue::Date { days_since_epoch }) => Some(*days_since_epoch),
        Value::String(text) => days_of(text),
        _ => None,
    }
}

/// The nanoseconds since midnight of a value a local time column can hold.
fn local_time_nanos(value: &Value) -> Option<i64> {
    match value {
        Value::Temporal(TemporalValue::LocalTime {
            nanos_since_midnight,
        }) => Some(*nanos_since_midnight),
        Value::Int(nanos) => Some(*nanos),
        _ => None,
    }
}

/// The days since 1970 of a text that is a date and nothing more.
fn days_of(text: &str) -> Option<i32> {
    let read = crate::datetime::TemporalParts::parse(text).ok()?;
    (read.time.is_none() && read.zone.is_none()).then_some(())?;
    Some(crate::datetime::epoch_days(read.date?))
}

/// Every value in the encoding of [`cypher_value_codec`].
fn tagged(cells: &[Option<&Value>]) -> LargeBinaryArray {
    let mut builder =
        arrow_array::builder::LargeBinaryBuilder::with_capacity(cells.len(), cells.len() * 16);
    for cell in cells {
        match present(*cell) {
            // A null is a null cell, never an encoded one: a filter, a count
            // and `IS NULL` look at the cell, not into its bytes.
            None => builder.append_null(),
            Some(value) => builder.append_value(cypher_value_codec::encode(value)),
        }
    }
    builder.finish()
}

fn fixed_size_binary(cells: &[Option<&Value>], size: i32) -> Result<ArrayRef, UniError> {
    let expected = || format!("{size} bytes");
    let encoded = cells
        .iter()
        .map(|cell| {
            let Some(value) = present(*cell) else {
                return Ok(None);
            };
            let bytes = match value {
                Value::Temporal(TemporalValue::Btic { lo, hi, meta }) if size == BTIC_BYTES => {
                    let btic = uni_btic::Btic::new(*lo, *hi, *meta)
                        .map_err(|e| refused(value, format!("a BTIC interval ({e})")))?;
                    uni_btic::encode::encode(&btic).to_vec()
                }
                Value::String(text) if size == BTIC_BYTES => {
                    let btic = uni_btic::parse::parse_btic_literal(text)
                        .map_err(|e| refused(value, format!("a BTIC interval ({e})")))?;
                    uni_btic::encode::encode(&btic).to_vec()
                }
                Value::Bytes(bytes) if size != BTIC_BYTES => bytes.clone(),
                _ => return Err(refused(value, expected())),
            };
            if i32::try_from(bytes.len()) != Ok(size) {
                return Err(refused(value, expected()));
            }
            Ok(Some(bytes))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let column = FixedSizeBinaryArray::try_from_sparse_iter_with_size(encoded.into_iter(), size)
        .map_err(arrow)?;
    Ok(Arc::new(column))
}

fn arrow(error: ArrowError) -> UniError {
    UniError::Storage {
        message: "a column of values could not be built".to_owned(),
        source: Some(Box::new(error)),
    }
}

/// Timestamps, of which a coarser unit than the value's keeps the start.
fn timestamps(
    cells: &[Option<&Value>],
    unit: TimeUnit,
    zone: Option<&Arc<str>>,
) -> Result<ArrayRef, UniError> {
    fn of<T: arrow_array::types::ArrowTimestampType>(
        cells: &[Option<&Value>],
        zone: Option<&Arc<str>>,
        nanos_per_unit: i64,
    ) -> Result<ArrayRef, UniError> {
        let mut builder = arrow_array::builder::PrimitiveBuilder::<T>::with_capacity(cells.len());
        for cell in cells {
            match present(*cell) {
                None => builder.append_null(),
                Some(value) => {
                    let nanos = instant_nanos(value)
                        .ok_or_else(|| refused(value, "a date and time from 1677 to 2262"))?;
                    builder.append_value(nanos.div_euclid(nanos_per_unit));
                }
            }
        }
        Ok(Arc::new(builder.finish().with_timezone_opt(zone.cloned())))
    }
    match unit {
        TimeUnit::Second => of::<TimestampSecondType>(cells, zone, 1_000_000_000),
        TimeUnit::Millisecond => of::<TimestampMillisecondType>(cells, zone, 1_000_000),
        TimeUnit::Microsecond => of::<TimestampMicrosecondType>(cells, zone, 1_000),
        TimeUnit::Nanosecond => of::<TimestampNanosecondType>(cells, zone, 1),
    }
}

/// The nanoseconds since 1970 a value a `TIMESTAMP` accepts stands for.
pub(crate) fn instant_nanos(value: &Value) -> Option<i64> {
    match value {
        Value::Temporal(
            TemporalValue::DateTime {
                nanos_since_epoch, ..
            }
            | TemporalValue::LocalDateTime { nanos_since_epoch },
        ) => Some(*nanos_since_epoch),
        Value::Int(nanos) => Some(*nanos),
        Value::String(text) => {
            let at = crate::datetime::parse_datetime_utc(text).ok()?;
            crate::datetime::nanos_from_civil(at.naive_utc()).ok()
        }
        _ => None,
    }
}

/// Lists of fixed length: vectors, binary vectors, or lists.
fn fixed_size_lists(
    cells: &[Option<&Value>],
    item: &Arc<Field>,
    size: i32,
    crdt: CrdtCodec,
) -> Result<ArrayRef, UniError> {
    let length = usize::try_from(size).unwrap_or(0);
    let valid: Vec<bool> = cells.iter().map(|c| present(*c).is_some()).collect();
    let items: ArrayRef = match item.data_type() {
        ArrowType::Float32 => {
            let mut numbers = Vec::with_capacity(cells.len() * length);
            for cell in cells {
                match present(*cell) {
                    None => numbers.resize(numbers.len() + length, 0.0),
                    Some(value) => {
                        let from = numbers.len();
                        if !push_vector(value, &mut numbers) || numbers.len() - from != length {
                            return Err(refused(value, format!("a vector of {size} numbers")));
                        }
                    }
                }
            }
            Arc::new(PrimitiveArray::<Float32Type>::from_iter_values(numbers))
        }
        ArrowType::UInt8 => {
            let mut lanes = Vec::with_capacity(cells.len() * length);
            for cell in cells {
                match present(*cell) {
                    None => lanes.resize(lanes.len() + length, 0),
                    Some(value) => {
                        let from = lanes.len();
                        if !push_binary_vector(value, &mut lanes) || lanes.len() - from != length {
                            return Err(refused(value, format!("a binary vector of {size} bytes")));
                        }
                    }
                }
            }
            Arc::new(PrimitiveArray::<UInt8Type>::from_iter_values(lanes))
        }
        _ => {
            let mut items = Vec::with_capacity(cells.len() * length);
            for cell in cells {
                match present(*cell) {
                    None => items.resize(items.len() + length, None),
                    Some(Value::List(list)) if list.len() == length => {
                        items.extend(list.iter().map(Some));
                    }
                    Some(value) => {
                        return Err(refused(value, format!("a list of {size} values")));
                    }
                }
            }
            encode_column(&items, item, crdt)?
        }
    };
    let column =
        FixedSizeListArray::try_new(Arc::clone(item), size, items, Some(NullBuffer::from(valid)))
            .map_err(arrow)?;
    Ok(Arc::new(column))
}

/// Appends the numbers of a vector. `false` if `value` is no vector: every item
/// of a list has to be a number, also those past the length of the vector.
fn push_vector(value: &Value, numbers: &mut Vec<f32>) -> bool {
    match value {
        Value::Vector(vector) => numbers.extend_from_slice(vector),
        Value::List(items) => {
            for item in items {
                let Some(number) = item.as_f64().and_then(narrowed) else {
                    return false;
                };
                numbers.push(number);
            }
        }
        _ => return false,
    }
    true
}

/// Appends the bytes of a binary vector. `false` if `value` is none, as for
/// [`push_vector`].
fn push_binary_vector(value: &Value, lanes: &mut Vec<u8>) -> bool {
    match value {
        Value::BinaryVector(bytes) => lanes.extend_from_slice(bytes),
        Value::List(items) => {
            for item in items {
                let Some(lane) = item.as_i64().and_then(|n| u8::try_from(n).ok()) else {
                    return false;
                };
                lanes.push(lane);
            }
        }
        _ => return false,
    }
    true
}

/// Lists, and maps as lists of their entries.
fn lists<O: OffsetSizeTrait>(
    cells: &[Option<&Value>],
    item: &Arc<Field>,
    crdt: CrdtCodec,
) -> Result<ArrayRef, UniError> {
    let mut lengths = Vec::with_capacity(cells.len());
    let mut valid = Vec::with_capacity(cells.len());
    let items: ArrayRef = if let Some((key, value)) = map_entry_fields(item.data_type()) {
        let mut keys = Vec::new();
        let mut held = Vec::new();
        for cell in cells {
            valid.push(present(*cell).is_some());
            match present(*cell) {
                None => lengths.push(0),
                Some(Value::Map(map)) => {
                    lengths.push(map.len());
                    for (k, v) in map.iter().collect::<BTreeMap<_, _>>() {
                        keys.push(k.as_str());
                        held.push(Some(v));
                    }
                }
                Some(other) => return Err(refused(other, "a map")),
            }
        }
        let keys: ArrayRef = match key.data_type() {
            ArrowType::LargeUtf8 => Arc::new(LargeStringArray::from(keys)),
            ArrowType::Utf8View => Arc::new(StringViewArray::from(keys)),
            _ => Arc::new(StringArray::from(keys)),
        };
        let held = encode_column(&held, value, crdt)?;
        let ArrowType::Struct(fields) = item.data_type() else {
            unreachable!("the entry of a map is a struct");
        };
        Arc::new(StructArray::try_new(fields.clone(), vec![keys, held], None).map_err(arrow)?)
    } else {
        let mut items = Vec::new();
        for cell in cells {
            valid.push(present(*cell).is_some());
            match present(*cell) {
                None => lengths.push(0),
                Some(Value::List(list)) => {
                    lengths.push(list.len());
                    items.extend(list.iter().map(Some));
                }
                Some(other) => return Err(refused(other, "a list")),
            }
        }
        encode_column(&items, item, crdt)?
    };
    if O::from_usize(items.len()).is_none() {
        return Err(storage(format!(
            "{} elements are too many for one column of lists",
            items.len()
        )));
    }
    let column = GenericListArray::<O>::try_new(
        Arc::clone(item),
        OffsetBuffer::from_lengths(lengths),
        items,
        Some(NullBuffer::from(valid)),
    )
    .map_err(arrow)?;
    Ok(Arc::new(column))
}

/// The struct layouts: times, sparse vectors, points, elements and records.
fn structs(
    cells: &[Option<&Value>],
    fields: &Fields,
    crdt: CrdtCodec,
) -> Result<ArrayRef, UniError> {
    let mut valid: Vec<bool> = cells.iter().map(|c| present(*c).is_some()).collect();
    let columns: Vec<ArrayRef> = match Layout::of(fields) {
        Layout::DateTime => {
            let mut nanos = Vec::with_capacity(cells.len());
            let mut offsets = Vec::with_capacity(cells.len());
            let mut names = Vec::with_capacity(cells.len());
            for cell in cells {
                let (at, offset, name) = match present(*cell) {
                    None => (None, None, None),
                    Some(Value::Temporal(TemporalValue::DateTime {
                        nanos_since_epoch,
                        offset_seconds,
                        timezone_name,
                    })) => (
                        Some(*nanos_since_epoch),
                        Some(*offset_seconds),
                        timezone_name.as_deref(),
                    ),
                    Some(Value::Temporal(TemporalValue::LocalDateTime { nanos_since_epoch })) => {
                        (Some(*nanos_since_epoch), None, None)
                    }
                    Some(other) => return Err(refused(other, "a date and time")),
                };
                nanos.push(at);
                offsets.push(offset);
                names.push(name);
            }
            vec![
                nanos_column(nanos, &fields[0]),
                Arc::new(PrimitiveArray::<Int32Type>::from(offsets)),
                Arc::new(StringArray::from(names)),
            ]
        }
        Layout::Time => {
            let mut nanos = Vec::with_capacity(cells.len());
            let mut offsets = Vec::with_capacity(cells.len());
            for cell in cells {
                let (at, offset) = match present(*cell) {
                    None => (None, None),
                    Some(Value::Temporal(TemporalValue::Time {
                        nanos_since_midnight,
                        offset_seconds,
                    })) => (Some(*nanos_since_midnight), Some(*offset_seconds)),
                    Some(Value::Temporal(TemporalValue::LocalTime {
                        nanos_since_midnight,
                    })) => (Some(*nanos_since_midnight), None),
                    Some(other) => return Err(refused(other, "a time")),
                };
                nanos.push(at);
                offsets.push(offset);
            }
            vec![
                nanos_column(nanos, &fields[0]),
                Arc::new(PrimitiveArray::<Int32Type>::from(offsets)),
            ]
        }
        Layout::Sparse => {
            let mut terms = Vec::new();
            let mut weights = Vec::new();
            let mut lengths = Vec::with_capacity(cells.len());
            for cell in cells {
                let Some(value) = present(*cell) else {
                    lengths.push(0);
                    continue;
                };
                let (indices, values) = value
                    .sparse_parts()
                    .ok_or_else(|| refused(value, "a sparse vector"))?;
                lengths.push(indices.len());
                terms.extend(indices);
                weights.extend(values);
            }
            let offsets = OffsetBuffer::<i32>::from_lengths(lengths);
            let part = |field: &Field, items: ArrayRef| -> Result<ArrayRef, UniError> {
                let ArrowType::List(item) = field.data_type() else {
                    unreachable!("the parts of a sparse vector are lists");
                };
                let list =
                    arrow_array::ListArray::try_new(Arc::clone(item), offsets.clone(), items, None);
                Ok(Arc::new(list.map_err(arrow)?))
            };
            vec![
                part(
                    &fields[0],
                    Arc::new(PrimitiveArray::<UInt32Type>::from(terms)),
                )?,
                part(
                    &fields[1],
                    Arc::new(PrimitiveArray::<Float32Type>::from(weights)),
                )?,
            ]
        }
        Layout::Point(kind) => points(cells, kind)?,
        Layout::Record => {
            // A map with a key the record has no field for would lose it; an
            // element's fields are its own.
            let holds = |map: &HashMap<String, Value>| {
                crate::value::entity_ref_from_map(map).is_some()
                    || map.keys().all(|key| fields.find(key).is_some())
            };
            for (cell, valid) in cells.iter().zip(&mut valid) {
                match present(*cell) {
                    None => *valid = false,
                    Some(value @ Value::Map(map)) if !holds(map) => {
                        let names: Vec<&str> = fields.iter().map(|f| f.name().as_str()).collect();
                        return Err(refused(value, format!("a map of {}", names.join(", "))));
                    }
                    Some(Value::Map(_) | Value::Node(_) | Value::Edge(_) | Value::Path(_)) => {}
                    Some(other) => return Err(refused(other, "a map or an element")),
                }
            }
            // Beside `_all_props`, a field `properties` is a user's property.
            let container = if fields.find("_all_props").is_some() {
                "_all_props"
            } else {
                "properties"
            };
            let mut columns = Vec::with_capacity(fields.len());
            for field in fields {
                let parts: Vec<Option<Value>> = cells
                    .iter()
                    .map(|cell| present(*cell).map(|v| struct_field(v, field.name(), container)))
                    .collect();
                let parts: Vec<Option<&Value>> = parts.iter().map(Option::as_ref).collect();
                columns.push(encode_column(&parts, field, crdt)?);
            }
            columns
        }
    };
    let column = StructArray::try_new(fields.clone(), columns, Some(NullBuffer::from(valid)))
        .map_err(arrow)?;
    Ok(Arc::new(column))
}

/// The first field of a time layout, in the type `field` gives it.
fn nanos_column(nanos: Vec<Option<i64>>, field: &Field) -> ArrayRef {
    match field.data_type() {
        ArrowType::Timestamp(_, zone) => Arc::new(
            PrimitiveArray::<TimestampNanosecondType>::from(nanos).with_timezone_opt(zone.clone()),
        ),
        ArrowType::Time64(_) => Arc::new(PrimitiveArray::<Time64NanosecondType>::from(nanos)),
        _ => Arc::new(PrimitiveArray::<Int64Type>::from(nanos)),
    }
}

/// The coordinates and `crs` of a map a column of such points holds.
///
/// `None` for a map with a coordinate missing, or with a key the column has no
/// field for, which would be lost: the `z` of a point in space, say.
pub(crate) fn point_parts(value: &Value, kind: PointType) -> Option<(Vec<f64>, &str)> {
    let (keys, default_crs) = point_keys(kind);
    let map = value.as_object()?;
    let held = |(key, value): (&String, &Value)| match key.as_str() {
        "type" => value.as_str() == Some("Point"),
        "crs" => true,
        key => value.is_null() || keys.contains(&key),
    };
    if !map.iter().all(held) {
        return None;
    }
    let coordinates = keys
        .iter()
        .map(|key| map.get(*key).and_then(Value::as_f64))
        .collect::<Option<Vec<f64>>>()?;
    let crs = match map.get("crs") {
        None | Some(Value::Null) => default_crs,
        Some(crs) => crs.as_str()?,
    };
    Some((coordinates, crs))
}

fn points(cells: &[Option<&Value>], kind: PointType) -> Result<Vec<ArrayRef>, UniError> {
    let (keys, default_crs) = point_keys(kind);
    let mut coordinates = vec![Vec::with_capacity(cells.len()); keys.len()];
    let mut systems = Vec::with_capacity(cells.len());
    for cell in cells {
        // The fields admit no null, so a null point has zeros nobody reads.
        let (point, crs) = match present(*cell) {
            None => (vec![0.0; keys.len()], default_crs),
            Some(value) => point_parts(value, kind)
                .ok_or_else(|| refused(value, format!("a point with {}", keys.join(", "))))?,
        };
        for (column, coordinate) in coordinates.iter_mut().zip(point) {
            column.push(coordinate);
        }
        systems.push(crs);
    }
    let mut columns: Vec<ArrayRef> = coordinates
        .into_iter()
        .map(|c| Arc::new(PrimitiveArray::<Float64Type>::from_iter_values(c)) as ArrayRef)
        .collect();
    columns.push(Arc::new(StringArray::from(systems)));
    Ok(columns)
}

/// What the struct column of an element holds in the field `name`.
///
/// Its properties are in the field `container`.
fn struct_field(value: &Value, name: &str, container: &str) -> Value {
    match value {
        Value::Node(node) if name == container => Value::Map(node.properties.clone()),
        Value::Edge(edge) if name == container => Value::Map(edge.properties.clone()),
        Value::Path(path) => match name {
            "nodes" => Value::List(path.nodes.iter().cloned().map(Value::Node).collect()),
            "relationships" => Value::List(path.edges.iter().cloned().map(Value::Edge).collect()),
            _ => Value::Null,
        },
        _ => value.entity_property(name),
    }
}

#[cfg(test)]
mod tests;
