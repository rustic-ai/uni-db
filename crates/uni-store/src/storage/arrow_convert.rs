// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The storage layer's view of [`uni_common::arrow_value`].
//!
//! Adds what that module cannot know, which is how a CRDT is read and written,
//! and the columns of timestamps and labels that hold no property.

use anyhow::Result;
use arrow_array::builder::TimestampNanosecondBuilder;
use arrow_array::{Array, ArrayRef, ListArray, StringArray};
use arrow_schema::{DataType as ArrowDataType, Field};
use std::collections::HashMap;
use std::sync::Arc;
use uni_common::DataType;
use uni_common::UniError;
use uni_common::Value;
use uni_common::arrow_value::{CellType, CrdtCodec, cell_to_value, encode_column, is_raw_bytes};
use uni_common::core::id::{Eid, Vid};
use uni_common::core::schema;

/// Build a timestamp column from a map of ID -> timestamp (nanoseconds).
///
/// Shared utility for building `_created_at` and `_updated_at` columns
/// in vertex and edge tables. Works with any hashable ID type (Vid, Eid, etc.).
fn build_timestamp_column_from_id_map<K, I>(
    ids: I,
    timestamps: Option<&HashMap<K, i64>>,
) -> ArrayRef
where
    K: Eq + std::hash::Hash,
    I: IntoIterator<Item = K>,
{
    let mut builder = TimestampNanosecondBuilder::new().with_timezone("UTC");
    for id in ids {
        match timestamps.and_then(|m| m.get(&id)) {
            Some(&ts) => builder.append_value(ts),
            None => builder.append_null(),
        }
    }
    Arc::new(builder.finish())
}

pub fn build_timestamp_column_from_vid_map<I>(
    ids: I,
    timestamps: Option<&HashMap<Vid, i64>>,
) -> ArrayRef
where
    I: IntoIterator<Item = Vid>,
{
    build_timestamp_column_from_id_map(ids, timestamps)
}

pub fn build_timestamp_column_from_eid_map<I>(
    ids: I,
    timestamps: Option<&HashMap<Eid, i64>>,
) -> ArrayRef
where
    I: IntoIterator<Item = Eid>,
{
    build_timestamp_column_from_id_map(ids, timestamps)
}

/// Build a timestamp column from an iterator of optional timestamps.
///
/// This is useful for building timestamp columns directly from entry structs.
pub fn build_timestamp_column<I>(timestamps: I) -> ArrayRef
where
    I: IntoIterator<Item = Option<i64>>,
{
    let mut builder = TimestampNanosecondBuilder::new().with_timezone("UTC");
    for ts in timestamps {
        builder.append_option(ts);
    }
    Arc::new(builder.finish())
}

/// Extract a `Vec<String>` from a single row of a `List<Utf8>` column.
///
/// Returns an empty vec when the row is null, the inner array is not a
/// `StringArray`, or the list is empty.  Null entries inside the list are
/// silently skipped.
pub fn labels_from_list_array(list_arr: &ListArray, row: usize) -> Vec<String> {
    if list_arr.is_null(row) {
        return Vec::new();
    }
    let values = list_arr.value(row);
    let Some(str_arr) = values.as_any().downcast_ref::<StringArray>() else {
        return Vec::new();
    };
    (0..str_arr.len())
        .filter(|&j| !str_arr.is_null(j))
        .map(|j| str_arr.value(j).to_string())
        .collect()
}

/// How this crate reads and writes the cells of a CRDT column.
///
/// A corrupt CRDT is unreadable, not null: a read reports it, unless the
/// `crdt_decode_mode` the executor installed for it ([`uni_crdt::read_mode`])
/// quarantines it.
pub const CRDT: CrdtCodec = CrdtCodec {
    read: |bytes| crdt_to_value(uni_crdt::decode_stored(bytes)),
    write: crdt_value_to_msgpack,
};

/// The value of a decoded CRDT: the map a property of it reads as.
///
/// # Errors
///
/// Fails if it did not decode.
pub(crate) fn crdt_to_value(
    decoded: Result<uni_crdt::Decoded, uni_crdt::CrdtError>,
) -> Result<Value, UniError> {
    let decoded = decoded.map_err(|e| UniError::Storage {
        message: format!("CRDT decode error: {e}"),
        source: None,
    })?;
    match decoded {
        uni_crdt::Decoded::Valid(crdt) => {
            serde_json::to_value(&*crdt)
                .map(Value::from)
                .map_err(|e| UniError::Storage {
                    message: "a decoded CRDT is no value".to_owned(),
                    source: Some(e.into()),
                })
        }
        uni_crdt::Decoded::Quarantined { raw, .. } => Ok(raw.map_or(Value::Null, Value::from)),
    }
}

/// The value in `row` of `col`, a column the engine wrote.
///
/// `declared` is the type the schema gives the property, or
/// [`type_hint_for_field`] of the column's field. Without it a `LargeBinary`
/// is read as encoded values. See [`cell_to_value`].
///
/// # Errors
///
/// As [`cell_to_value`].
pub fn arrow_to_value(col: &dyn Array, row: usize, declared: Option<&DataType>) -> Result<Value> {
    let cell = declared.map_or_else(
        || CellType::tagged(CRDT),
        |declared| CellType::declared(declared, CRDT),
    );
    Ok(cell_to_value(col, row, cell)?)
}

/// The value in `row` of `col`, a column of `field` that the engine wrote.
///
/// # Errors
///
/// As [`cell_to_value`].
pub fn column_value(col: &dyn Array, row: usize, field: &Field) -> Result<Value, UniError> {
    cell_to_value(col, row, CellType::engine(field, CRDT))
}

/// The type to read a column of `field` as, when its Arrow type does not say.
///
/// `Some(Bytes)` for a column marked as raw bytes, which its Arrow type does
/// not tell from one of encoded values.
#[must_use]
pub fn type_hint_for_field(field: &Field) -> Option<&'static DataType> {
    is_raw_bytes(field).then_some(&DataType::Bytes)
}

/// The column of type `dt` that holds `values`.
///
/// # Errors
///
/// As [`encode_column`]: a value `dt` cannot hold is refused.
pub fn values_to_array(values: &[Value], dt: &ArrowDataType) -> Result<ArrayRef> {
    values_to_column(values, &Field::new("value", dt.clone(), true))
}

/// The column of `field`, by whose marker raw bytes are told, for `values`.
///
/// # Errors
///
/// As [`encode_column`].
pub fn values_to_column(values: &[Value], field: &Field) -> Result<ArrayRef> {
    let cells: Vec<Option<&Value>> = values.iter().map(Some).collect();
    Ok(encode_column(&cells, field, CRDT)?)
}

/// The field a column of the property `name`, declared `data_type`, has.
fn declared_field(name: &str, data_type: &DataType) -> Field {
    let field = Field::new(name, data_type.to_arrow(), true);
    if matches!(data_type, DataType::Bytes) {
        field.with_metadata(schema::raw_bytes_field_metadata())
    } else {
        field
    }
}

/// Builds the stored column of one declared property.
#[derive(Debug, Clone, Copy)]
pub struct PropertyExtractor<'a> {
    name: &'a str,
    data_type: &'a DataType,
}

impl<'a> PropertyExtractor<'a> {
    /// An extractor of the property `name`, declared `data_type`.
    #[must_use]
    pub fn new(name: &'a str, data_type: &'a DataType) -> Self {
        Self { name, data_type }
    }

    /// The column of the property of `len` rows, which `get` gives.
    ///
    /// A row without the property is null. So is a row marked in `deleted`
    /// whose value the type does not hold: nobody reads it.
    ///
    /// # Errors
    ///
    /// Fails, naming the property, if a row that is not deleted has a value
    /// the type does not hold.
    pub fn build_column<'v>(
        &self,
        len: usize,
        deleted: &[bool],
        get: impl Fn(usize) -> Option<&'v Value>,
    ) -> Result<ArrayRef> {
        let cells: Vec<Option<&Value>> = (0..len)
            .map(|row| {
                let gone = deleted.get(row).copied().unwrap_or(false);
                get(row).filter(|v| !gone || self.data_type.stores_as_is(v))
            })
            .collect();
        encode_column(&cells, &declared_field(self.name, self.data_type), CRDT)
            .map_err(|e| self.refusal(&cells, e).into())
    }

    /// `error` with the property and the first of `cells` it is about.
    fn refusal(&self, cells: &[Option<&Value>], error: UniError) -> UniError {
        let UniError::Type { .. } = error else {
            return error;
        };
        let misfit = cells.iter().enumerate().find_map(|(row, cell)| {
            let value = (*cell)?;
            (!self.data_type.stores_as_is(value)).then(|| {
                let reason = self.data_type.check_vector_dims(value).err();
                (
                    row,
                    reason.map_or_else(|| error.to_string(), |e| e.to_string()),
                )
            })
        });
        let (at, reason) = misfit.map_or_else(
            || (String::new(), error.to_string()),
            |(row, reason)| (format!(" in row {row}"), reason),
        );
        UniError::Type {
            expected: format!(
                "TypeError: property '{}' is declared {:?} but{at}: {reason}",
                self.name, self.data_type
            ),
            actual: String::new(),
        }
    }
}

/// Encodes an in-memory CRDT property value (JSON text from Cypher, or a
/// parsed map) as the MessagePack bytes a CRDT column stores.
///
/// The value goes through [`uni_crdt::decode()`]. Write paths refuse an invalid
/// payload, so a failure here means state written before validation existed
/// (an older WAL or buffer). Such a value is quarantined, not dropped: it is
/// stored unchanged, so a read reports it under the configured
/// [`uni_crdt::CrdtDecodeMode`] (a typed error under `Strict`) instead of
/// reading as `NULL`.
///
/// # Errors
///
/// Fails if the CRDT does not encode.
pub fn crdt_value_to_msgpack(val: &Value) -> Result<Vec<u8>, UniError> {
    let failed = |e: Box<dyn std::error::Error + Send + Sync>| UniError::Storage {
        message: "a CRDT property failed to encode".to_owned(),
        source: Some(e),
    };
    let json: serde_json::Value = match val {
        // Text that is not JSON is no CRDT either: kept, as any other.
        Value::String(s) => {
            serde_json::from_str(s).unwrap_or_else(|_| serde_json::Value::String(s.clone()))
        }
        other => other.clone().into(),
    };
    match uni_crdt::decode(&json) {
        Ok(crdt) => crdt.to_msgpack().map_err(|e| failed(e.into())),
        Err(e) => {
            tracing::error!(
                error = %e,
                "quarantining an invalid CRDT property: stored unchanged, reads report it"
            );
            rmp_serde::to_vec_named(&json).map_err(|e| failed(e.into()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{
        BooleanArray, DurationMicrosecondArray, FixedSizeListArray, Float32Array, Float64Array,
        Int64Array, LargeStringArray, StructArray, UInt8Array,
        builder::{BinaryBuilder, Time64MicrosecondBuilder, TimestampNanosecondBuilder},
    };
    use std::collections::HashMap;
    use uni_common::TemporalValue;
    use uni_crdt::{Crdt, GCounter};

    /// `values` as the column of a property declared `declared`.
    fn declared_array(declared: &DataType, values: &[Value]) -> ArrayRef {
        values_to_array(values, &declared.to_arrow()).unwrap()
    }

    #[test]
    fn a_microsecond_column_holds_microseconds() {
        use arrow_schema::TimeUnit;

        let nanos = 1_577_836_800_000_000_000;
        let value = Value::Temporal(TemporalValue::LocalDateTime {
            nanos_since_epoch: nanos,
        });
        let want = ArrowDataType::Timestamp(TimeUnit::Microsecond, None);
        let array = values_to_array(&[value], &want).unwrap();
        assert_eq!(array.data_type(), &want);
        let micros = array
            .as_any()
            .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
            .expect("microsecond array")
            .value(0);
        assert_eq!(micros, nanos / 1000);
    }

    #[test]
    fn test_sparse_vector_columnar_roundtrip_and_no_silent_null() {
        use crate::storage::value_codec::{CrdtDecodeMode, decode_column_value};

        let dt = DataType::SparseVector { dimensions: 100 };
        let v0 = Value::SparseVector {
            indices: vec![1, 5, 9],
            values: vec![0.5, -1.0, 2.0],
        };
        // An empty sparse vector must round-trip as empty lists, not null.
        let v1 = Value::SparseVector {
            indices: vec![],
            values: vec![],
        };
        // row 2 is a tombstone → decodes back to Null.
        let props = [Some(v0.clone()), Some(v1.clone()), None];
        let deleted = [false, false, true];

        let extractor = PropertyExtractor::new("emb", &dt);
        let col = extractor
            .build_column(3, &deleted, |i| props[i].as_ref())
            .unwrap();

        // Full-fidelity decode → uni_common::Value::SparseVector.
        assert_eq!(
            decode_column_value(&col, &dt, 0, CrdtDecodeMode::Strict).unwrap(),
            v0
        );
        assert_eq!(
            decode_column_value(&col, &dt, 1, CrdtDecodeMode::Strict).unwrap(),
            v1
        );
        assert_eq!(
            decode_column_value(&col, &dt, 2, CrdtDecodeMode::Strict).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn test_arrow_to_value_string() {
        let arr = StringArray::from(vec![Some("hello"), None, Some("world")]);
        assert_eq!(
            arrow_to_value(&arr, 0, None).unwrap(),
            Value::String("hello".to_string())
        );
        assert_eq!(arrow_to_value(&arr, 1, None).unwrap(), Value::Null);
        assert_eq!(
            arrow_to_value(&arr, 2, None).unwrap(),
            Value::String("world".to_string())
        );
    }

    /// `LargeUtf8` is a distinct Arrow type from `Utf8` and needs its own
    /// downcast — this decoder had a `StringArray` arm but no
    /// `LargeStringArray` one, so every `LargeUtf8` column fell through to the
    /// trailing `Value::Null` fallback.
    ///
    /// Locy hit this on every string literal and every string-returning
    /// function in a `YIELD` (all typed `LargeUtf8` by `infer_expr_type`),
    /// reporting NULL from `derived` while `QUERY` — which never touches Arrow
    /// — reported the real value.
    #[test]
    fn test_arrow_to_value_large_string() {
        let arr = LargeStringArray::from(vec![Some("hello"), None, Some("world")]);
        assert_eq!(
            arrow_to_value(&arr, 0, None).unwrap(),
            Value::String("hello".to_string())
        );
        assert_eq!(arrow_to_value(&arr, 1, None).unwrap(), Value::Null);
        assert_eq!(
            arrow_to_value(&arr, 2, None).unwrap(),
            Value::String("world".to_string())
        );
    }

    #[test]
    fn test_arrow_to_value_int64() {
        let arr = Int64Array::from(vec![Some(42), None, Some(-10)]);
        assert_eq!(arrow_to_value(&arr, 0, None).unwrap(), Value::Int(42));
        assert_eq!(arrow_to_value(&arr, 1, None).unwrap(), Value::Null);
        assert_eq!(arrow_to_value(&arr, 2, None).unwrap(), Value::Int(-10));
    }

    #[test]
    #[allow(clippy::approx_constant)]
    fn test_arrow_to_value_float64() {
        let arr = Float64Array::from(vec![Some(3.14), None]);
        assert_eq!(arrow_to_value(&arr, 0, None).unwrap(), Value::Float(3.14));
        assert_eq!(arrow_to_value(&arr, 1, None).unwrap(), Value::Null);
    }

    #[test]
    fn test_arrow_to_value_bool() {
        let arr = BooleanArray::from(vec![Some(true), Some(false), None]);
        assert_eq!(arrow_to_value(&arr, 0, None).unwrap(), Value::Bool(true));
        assert_eq!(arrow_to_value(&arr, 1, None).unwrap(), Value::Bool(false));
        assert_eq!(arrow_to_value(&arr, 2, None).unwrap(), Value::Null);
    }

    #[test]
    fn test_values_to_array_int64() {
        let values = vec![Value::Int(1), Value::Int(2), Value::Null, Value::Int(4)];
        let arr = values_to_array(&values, &ArrowDataType::Int64).unwrap();
        assert_eq!(arr.len(), 4);

        let int_arr = arr.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(int_arr.value(0), 1);
        assert_eq!(int_arr.value(1), 2);
        assert!(int_arr.is_null(2));
        assert_eq!(int_arr.value(3), 4);
    }

    #[test]
    fn test_values_to_array_string() {
        let values = vec![
            Value::String("a".to_string()),
            Value::String("b".to_string()),
            Value::Null,
        ];
        let arr = values_to_array(&values, &ArrowDataType::Utf8).unwrap();
        assert_eq!(arr.len(), 3);

        let str_arr = arr.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(str_arr.value(0), "a");
        assert_eq!(str_arr.value(1), "b");
        assert!(str_arr.is_null(2));
    }

    #[test]
    fn test_property_extractor_string() {
        let props: Vec<HashMap<String, Value>> = vec![
            [("name".to_string(), Value::String("Alice".to_string()))]
                .into_iter()
                .collect(),
            [("name".to_string(), Value::String("Bob".to_string()))]
                .into_iter()
                .collect(),
            HashMap::new(),
        ];
        let deleted = vec![false, false, true];

        let extractor = PropertyExtractor::new("name", &DataType::String);
        let arr = extractor
            .build_column(3, &deleted, |i| props[i].get("name"))
            .unwrap();

        let str_arr = arr.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(str_arr.value(0), "Alice");
        assert_eq!(str_arr.value(1), "Bob");
        assert_eq!(str_arr.value(2), ""); // Deleted entries get default
    }

    #[test]
    fn test_property_extractor_int64() {
        let props: Vec<HashMap<String, Value>> = vec![
            [("age".to_string(), Value::Int(25))].into_iter().collect(),
            [("age".to_string(), Value::Int(30))].into_iter().collect(),
            HashMap::new(),
        ];
        let deleted = vec![false, false, true];

        let extractor = PropertyExtractor::new("age", &DataType::Int64);
        let arr = extractor
            .build_column(3, &deleted, |i| props[i].get("age"))
            .unwrap();

        let int_arr = arr.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(int_arr.value(0), 25);
        assert_eq!(int_arr.value(1), 30);
        assert_eq!(int_arr.value(2), 0); // Deleted entries get default
    }

    #[test]
    fn test_property_extractor_bytes_roundtrip() {
        let blob = vec![0u8, 1, 2, 255];
        let props: Vec<HashMap<String, Value>> = vec![
            [("blob".to_string(), Value::Bytes(blob.clone()))]
                .into_iter()
                .collect(),
            [("blob".to_string(), Value::Bytes(Vec::new()))]
                .into_iter()
                .collect(),
            HashMap::new(),
        ];
        let deleted = vec![false, false, false];

        let extractor = PropertyExtractor::new("blob", &DataType::Bytes);
        let arr = extractor
            .build_column(3, &deleted, |i| props[i].get("blob"))
            .unwrap();

        // Decode each row through arrow_to_value with Bytes hint.
        assert_eq!(
            arrow_to_value(arr.as_ref(), 0, Some(&DataType::Bytes)).unwrap(),
            Value::Bytes(blob)
        );
        assert_eq!(
            arrow_to_value(arr.as_ref(), 1, Some(&DataType::Bytes)).unwrap(),
            Value::Bytes(Vec::new())
        );
        // Missing property → null in the Arrow array.
        assert_eq!(
            arrow_to_value(arr.as_ref(), 2, Some(&DataType::Bytes)).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn test_bytes_vs_cypher_value_disambiguation() {
        // A LargeBinary column tagged as DataType::Bytes must NOT be decoded
        // through the CypherValue MessagePack codec, even though both share
        // the same Arrow physical type.
        let raw = vec![0xDEu8, 0xAD, 0xBE, 0xEF];
        let props: Vec<HashMap<String, Value>> = vec![
            [("blob".to_string(), Value::Bytes(raw.clone()))]
                .into_iter()
                .collect(),
        ];
        let extractor = PropertyExtractor::new("blob", &DataType::Bytes);
        let arr = extractor
            .build_column(1, &[false], |i| props[i].get("blob"))
            .unwrap();
        // With schema hint: raw bytes returned.
        assert_eq!(
            arrow_to_value(arr.as_ref(), 0, Some(&DataType::Bytes)).unwrap(),
            Value::Bytes(raw)
        );
    }

    #[test]
    fn test_data_type_bytes_to_arrow() {
        assert_eq!(DataType::Bytes.to_arrow(), ArrowDataType::LargeBinary);
    }

    #[test]
    fn test_arrow_to_value_time64() {
        // Test Time64MicrosecondArray legacy fallback (micros→nanos conversion)
        let mut builder = Time64MicrosecondBuilder::new();
        // 10:30:45 = 10*3600 + 30*60 + 45 = 37845 seconds = 37845000000 microseconds
        builder.append_value(37_845_000_000);
        // 00:00:00 = 0 microseconds
        builder.append_value(0);
        // 23:59:59.123456 = 86399.123456 seconds
        builder.append_value(86_399_123_456);
        builder.append_null();

        let arr = builder.finish();
        // Arrow→Value returns Value::Temporal(LocalTime) with nanos (micros * 1000)
        assert_eq!(
            arrow_to_value(&arr, 0, None).unwrap().to_string(),
            "10:30:45"
        );
        assert_eq!(arrow_to_value(&arr, 1, None).unwrap().to_string(), "00:00");
        assert_eq!(
            arrow_to_value(&arr, 2, None).unwrap().to_string(),
            "23:59:59.123456"
        );
        assert_eq!(arrow_to_value(&arr, 3, None).unwrap(), Value::Null);
    }

    #[test]
    fn test_arrow_to_value_duration() {
        // Test DurationMicrosecondArray conversion
        // Arrow→Value now returns Value::Temporal(Duration)
        let arr = DurationMicrosecondArray::from(vec![
            Some(1_000_000),      // 1 second in microseconds
            Some(3_600_000_000),  // 1 hour
            Some(86_400_000_000), // 1 day
            None,
        ]);

        assert_eq!(arrow_to_value(&arr, 0, None).unwrap().to_string(), "PT1S");
        assert_eq!(arrow_to_value(&arr, 1, None).unwrap().to_string(), "PT1H");
        assert_eq!(arrow_to_value(&arr, 2, None).unwrap().to_string(), "PT24H");
        assert_eq!(arrow_to_value(&arr, 3, None).unwrap(), Value::Null);
    }

    #[test]
    fn test_arrow_to_value_binary_crdt() {
        // Test BinaryArray (CRDT) conversion - round-trip test
        let mut builder = BinaryBuilder::new();

        // Create a GCounter CRDT and serialize it
        let mut counter = GCounter::new();
        counter.increment("actor1", 5);
        let crdt = Crdt::GCounter(counter);
        let bytes = crdt.to_msgpack().unwrap();
        builder.append_value(&bytes);

        // Add a null value
        builder.append_null();

        let arr = builder.finish();

        // The first value should deserialize back to a map
        let result = arrow_to_value(&arr, 0, None).unwrap();
        assert!(result.as_object().is_some());
        let obj = result.as_object().unwrap();
        // GCounter serializes with tag "t": "gc"
        assert_eq!(obj.get("t"), Some(&Value::String("gc".to_string())));

        // Null value should return null
        assert_eq!(arrow_to_value(&arr, 1, None).unwrap(), Value::Null);
    }

    #[test]
    fn test_datetime_struct_encode_decode_roundtrip() {
        // Test DateTime struct encoding with offset and timezone preservation
        let values = vec![
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: 441763200000000000, // 1984-01-01T00:00:00Z
                offset_seconds: 3600,                  // +01:00
                timezone_name: Some("Europe/Paris".to_string()),
            }),
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: 1704067200000000000, // 2024-01-01T00:00:00Z
                offset_seconds: -18000,                 // -05:00
                timezone_name: None,
            }),
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: 0, // Unix epoch
                offset_seconds: 0,
                timezone_name: Some("UTC".to_string()),
            }),
        ];

        // Encode to Arrow struct
        let arr_ref = declared_array(&DataType::DateTime, &values);
        let arr = arr_ref.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(arr.len(), 3);

        // Decode back to Value
        let decoded_0 = arrow_to_value(arr_ref.as_ref(), 0, Some(&DataType::DateTime)).unwrap();
        let decoded_1 = arrow_to_value(arr_ref.as_ref(), 1, Some(&DataType::DateTime)).unwrap();
        let decoded_2 = arrow_to_value(arr_ref.as_ref(), 2, Some(&DataType::DateTime)).unwrap();

        // Verify round-trip preserves all fields
        assert_eq!(decoded_0, values[0]);
        assert_eq!(decoded_1, values[1]);
        assert_eq!(decoded_2, values[2]);

        // Verify struct field extraction
        if let Value::Temporal(TemporalValue::DateTime {
            nanos_since_epoch,
            offset_seconds,
            timezone_name,
        }) = decoded_0
        {
            assert_eq!(nanos_since_epoch, 441763200000000000);
            assert_eq!(offset_seconds, 3600);
            assert_eq!(timezone_name, Some("Europe/Paris".to_string()));
        } else {
            panic!("Expected DateTime value");
        }
    }

    #[test]
    fn test_datetime_struct_null_handling() {
        // Test DateTime struct with null values
        let values = vec![
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: 441763200000000000,
                offset_seconds: 3600,
                timezone_name: Some("Europe/Paris".to_string()),
            }),
            Value::Null,
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: 0,
                offset_seconds: 0,
                timezone_name: None,
            }),
        ];

        let arr_ref = declared_array(&DataType::DateTime, &values);
        let arr = arr_ref.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(arr.len(), 3);

        // Check first value is valid
        let decoded_0 = arrow_to_value(arr_ref.as_ref(), 0, Some(&DataType::DateTime)).unwrap();
        assert_eq!(decoded_0, values[0]);

        // Check second value is null
        assert!(arr.is_null(1));
        let decoded_1 = arrow_to_value(arr_ref.as_ref(), 1, Some(&DataType::DateTime)).unwrap();
        assert_eq!(decoded_1, Value::Null);

        // Check third value is valid
        let decoded_2 = arrow_to_value(arr_ref.as_ref(), 2, Some(&DataType::DateTime)).unwrap();
        assert_eq!(decoded_2, values[2]);
    }

    #[test]
    fn test_datetime_struct_boundary_values() {
        // Test boundary values: offset=0, large positive/negative offsets
        let values = vec![
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: 441763200000000000,
                offset_seconds: 0, // UTC
                timezone_name: None,
            }),
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: 441763200000000000,
                offset_seconds: 43200, // +12:00 (max typical offset)
                timezone_name: None,
            }),
            Value::Temporal(TemporalValue::DateTime {
                nanos_since_epoch: 441763200000000000,
                offset_seconds: -43200, // -12:00 (min typical offset)
                timezone_name: None,
            }),
        ];

        let arr_ref = declared_array(&DataType::DateTime, &values);
        let arr = arr_ref.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(arr.len(), 3);

        // Verify round-trip for all boundary values
        for (i, expected) in values.iter().enumerate() {
            let decoded = arrow_to_value(arr_ref.as_ref(), i, Some(&DataType::DateTime)).unwrap();
            assert_eq!(&decoded, expected);
        }
    }

    #[test]
    fn test_datetime_old_schema_migration() {
        // Test backward compatibility: TimestampNanosecondArray → DateTime with offset=0
        let mut builder = TimestampNanosecondBuilder::new().with_timezone("UTC");
        builder.append_value(441763200000000000); // 1984-01-01T00:00:00Z
        builder.append_value(1704067200000000000); // 2024-01-01T00:00:00Z
        builder.append_null();

        let arr = builder.finish();

        // Decode with DataType::DateTime hint should migrate old schema
        let decoded_0 = arrow_to_value(&arr, 0, Some(&DataType::DateTime)).unwrap();
        let _decoded_1 = arrow_to_value(&arr, 1, Some(&DataType::DateTime)).unwrap();
        let decoded_2 = arrow_to_value(&arr, 2, Some(&DataType::DateTime)).unwrap();

        // Old schema should default to offset=0, preserve timezone
        if let Value::Temporal(TemporalValue::DateTime {
            nanos_since_epoch,
            offset_seconds,
            timezone_name,
        }) = decoded_0
        {
            assert_eq!(nanos_since_epoch, 441763200000000000);
            assert_eq!(offset_seconds, 0);
            assert_eq!(timezone_name, Some("UTC".to_string()));
        } else {
            panic!("Expected DateTime value");
        }

        // Verify null handling
        assert_eq!(decoded_2, Value::Null);
    }

    #[test]
    fn test_time_struct_encode_decode_roundtrip() {
        // Test Time struct encoding with offset preservation
        let values = vec![
            Value::Temporal(TemporalValue::Time {
                nanos_since_midnight: 37845000000000, // 10:30:45
                offset_seconds: 3600,                 // +01:00
            }),
            Value::Temporal(TemporalValue::Time {
                nanos_since_midnight: 0, // 00:00:00
                offset_seconds: 0,
            }),
            Value::Temporal(TemporalValue::Time {
                nanos_since_midnight: 86399999999999, // 23:59:59.999999999
                offset_seconds: -18000,               // -05:00
            }),
        ];

        // Encode to Arrow struct
        let arr_ref = declared_array(&DataType::Time, &values);
        let arr = arr_ref.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(arr.len(), 3);

        // Decode back to Value
        let decoded_0 = arrow_to_value(arr_ref.as_ref(), 0, Some(&DataType::Time)).unwrap();
        let decoded_1 = arrow_to_value(arr_ref.as_ref(), 1, Some(&DataType::Time)).unwrap();
        let decoded_2 = arrow_to_value(arr_ref.as_ref(), 2, Some(&DataType::Time)).unwrap();

        // Verify round-trip preserves all fields
        assert_eq!(decoded_0, values[0]);
        assert_eq!(decoded_1, values[1]);
        assert_eq!(decoded_2, values[2]);

        // Verify struct field extraction
        if let Value::Temporal(TemporalValue::Time {
            nanos_since_midnight,
            offset_seconds,
        }) = decoded_0
        {
            assert_eq!(nanos_since_midnight, 37845000000000);
            assert_eq!(offset_seconds, 3600);
        } else {
            panic!("Expected Time value");
        }
    }

    #[test]
    fn test_time_struct_null_handling() {
        // Test Time struct with null values
        let values = vec![
            Value::Temporal(TemporalValue::Time {
                nanos_since_midnight: 37845000000000,
                offset_seconds: 3600,
            }),
            Value::Null,
            Value::Temporal(TemporalValue::Time {
                nanos_since_midnight: 0,
                offset_seconds: 0,
            }),
        ];

        let arr_ref = declared_array(&DataType::Time, &values);
        let arr = arr_ref.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(arr.len(), 3);

        // Check first value is valid
        let decoded_0 = arrow_to_value(arr_ref.as_ref(), 0, Some(&DataType::Time)).unwrap();
        assert_eq!(decoded_0, values[0]);

        // Check second value is null
        assert!(arr.is_null(1));
        let decoded_1 = arrow_to_value(arr_ref.as_ref(), 1, Some(&DataType::Time)).unwrap();
        assert_eq!(decoded_1, Value::Null);

        // Check third value is valid
        let decoded_2 = arrow_to_value(arr_ref.as_ref(), 2, Some(&DataType::Time)).unwrap();
        assert_eq!(decoded_2, values[2]);
    }

    /// A `localtime` is stored in the Time struct with a null offset. With the
    /// column's type hint that read as NULL, without it as a map.
    #[test]
    fn a_time_struct_without_an_offset_is_a_local_time() {
        let value = Value::Temporal(TemporalValue::LocalTime {
            nanos_since_midnight: 43_200_000_000_001,
        });
        let column = declared_array(&DataType::Time, &[value.clone(), Value::Null]);
        for hint in [Some(&DataType::Time), None] {
            assert_eq!(arrow_to_value(column.as_ref(), 0, hint).unwrap(), value);
            assert_eq!(
                arrow_to_value(column.as_ref(), 1, hint).unwrap(),
                Value::Null
            );
        }
    }

    /// What a column of vectors of three numbers makes of `value`.
    fn vector_of_three(value: Option<Value>, deleted: bool) -> Result<Value> {
        let declared = DataType::Vector { dimensions: 3 };
        let column = PropertyExtractor::new("v", &declared)
            .build_column(1, &[deleted], |_| value.as_ref())?;
        assert_eq!(column.len(), 1);
        arrow_to_value(column.as_ref(), 0, Some(&declared))
    }

    #[test]
    fn a_vector_column_takes_vectors_and_lists_of_numbers_of_its_length() {
        let want = Value::Vector(vec![1.0, 2.0, 3.0]);
        for value in [
            want.clone(),
            Value::List(vec![
                Value::Float(1.0),
                Value::Float(2.0),
                Value::Float(3.0),
            ]),
            Value::List(vec![Value::Int(1), Value::Int(2), Value::Int(3)]),
        ] {
            assert_eq!(vector_of_three(Some(value), false).unwrap(), want);
        }
    }

    #[test]
    fn a_vector_column_refuses_every_other_value() {
        for value in [
            Value::Vector(vec![1.0, 2.0]),
            Value::List(vec![Value::Float(1.0), Value::Float(2.0)]),
            Value::String("not a vector".to_string()),
        ] {
            let refused = vector_of_three(Some(value.clone()), false);
            assert!(refused.is_err(), "{value:?}: {refused:?}");
            // A deleted row's value is read by nobody.
            assert_eq!(vector_of_three(Some(value), true).unwrap(), Value::Null);
        }
    }

    #[test]
    fn a_vector_column_holds_a_null_for_no_vector() {
        for value in [None, Some(Value::Null)] {
            for deleted in [false, true] {
                let read = vector_of_three(value.clone(), deleted).unwrap();
                assert_eq!(read, Value::Null);
            }
        }
    }

    // Tests for values_to_array with FixedSizeList

    #[test]
    fn test_values_to_fixed_size_list_vector_with_nulls() {
        let values = vec![
            Value::Vector(vec![1.0, 2.0]),
            Value::Null,
            Value::Vector(vec![3.0, 4.0]),
        ];
        let arr_ref = values_to_array(
            &values,
            &ArrowDataType::FixedSizeList(
                Arc::new(Field::new("item", ArrowDataType::Float32, false)),
                2,
            ),
        )
        .unwrap();

        let arr = arr_ref
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();

        assert_eq!(arr.len(), 3);
        assert!(arr.is_valid(0));
        assert!(!arr.is_valid(1)); // Null value
        assert!(arr.is_valid(2));
    }

    #[test]
    fn test_values_to_fixed_size_list_from_list() {
        let values = vec![
            Value::List(vec![Value::Float(1.0), Value::Float(2.0)]),
            Value::List(vec![Value::Int(3), Value::Int(4)]),
        ];
        let arr_ref = values_to_array(
            &values,
            &ArrowDataType::FixedSizeList(
                Arc::new(Field::new("item", ArrowDataType::Float32, false)),
                2,
            ),
        )
        .unwrap();

        let arr = arr_ref
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();

        assert_eq!(arr.len(), 2);
        assert!(arr.is_valid(0));
        assert!(arr.is_valid(1));

        // Check values
        let child = arr
            .values()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert_eq!(child.value(0), 1.0);
        assert_eq!(child.value(1), 2.0);
        assert_eq!(child.value(2), 3.0);
        assert_eq!(child.value(3), 4.0);
    }

    /// They became nulls.
    #[test]
    fn a_vector_column_refuses_what_is_no_vector_of_its_length() {
        let pair = ArrowDataType::FixedSizeList(
            Arc::new(Field::new("item", ArrowDataType::Float32, false)),
            2,
        );
        for value in [
            Value::Vector(vec![1.0, 2.0, 3.0]),
            Value::List(vec![Value::Float(4.0)]),
            Value::String("invalid".to_string()),
        ] {
            let refused = values_to_array(&[Value::Null, value], &pair);
            assert!(refused.is_err(), "{refused:?}");
        }
    }

    #[test]
    fn test_values_to_fixed_size_list_all_nulls() {
        let values = vec![Value::Null, Value::Null, Value::Null];
        let arr_ref = values_to_array(
            &values,
            &ArrowDataType::FixedSizeList(
                Arc::new(Field::new("item", ArrowDataType::Float32, false)),
                3,
            ),
        )
        .unwrap();

        let arr = arr_ref
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();

        assert_eq!(arr.len(), 3);
        assert!(!arr.is_valid(0));
        assert!(!arr.is_valid(1));
        assert!(!arr.is_valid(2));

        // Verify child array length is correct (3 rows × 3 dims = 9)
        let child = arr
            .values()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert_eq!(child.len(), 9);
    }

    #[test]
    fn test_values_to_fixed_size_list_mixed_types() {
        let values = vec![
            Value::Vector(vec![1.0, 2.0]),
            Value::List(vec![Value::Float(3.0), Value::Float(4.0)]),
            Value::Null,
        ];
        let arr_ref = values_to_array(
            &values,
            &ArrowDataType::FixedSizeList(
                Arc::new(Field::new("item", ArrowDataType::Float32, false)),
                2,
            ),
        )
        .unwrap();

        let arr = arr_ref
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();

        assert_eq!(arr.len(), 3);
        assert!(arr.is_valid(0)); // Value::Vector
        assert!(arr.is_valid(1)); // Value::List
        assert!(!arr.is_valid(2)); // Value::Null

        // Check values for valid entries
        let child = arr
            .values()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert_eq!(child.value(0), 1.0);
        assert_eq!(child.value(1), 2.0);
        assert_eq!(child.value(2), 3.0);
        assert_eq!(child.value(3), 4.0);
    }

    // Tests for the vector columns of PropertyExtractor

    #[test]
    fn test_build_vector_column_with_nulls_and_deleted() {
        let data_type = DataType::Vector { dimensions: 3 };
        let extractor = PropertyExtractor::new("test_vec", &data_type);

        let props = [
            Some(Value::Vector(vec![1.0, 2.0, 3.0])),
            None,              // Missing property
            Some(Value::Null), // Null value
            Some(Value::Vector(vec![4.0, 5.0, 6.0])),
        ];
        let deleted = [false, false, false, true]; // Last one is deleted

        let arr_ref = extractor
            .build_column(4, &deleted, |i| props[i].as_ref())
            .unwrap();

        let arr = arr_ref
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();

        assert_eq!(arr.len(), 4);
        assert!(arr.is_valid(0)); // Valid vector
        assert!(!arr.is_valid(1)); // Missing property
        assert!(!arr.is_valid(2)); // Null value
        assert!(arr.is_valid(3)); // Deleted entry: its value fits, so it stays

        // Check values
        let child = arr
            .values()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert_eq!(child.value(0), 1.0);
        assert_eq!(child.value(1), 2.0);
        assert_eq!(child.value(2), 3.0);
        // Indices 3-5: zeros for missing
        // Indices 6-8: zeros for null
        assert_eq!(child.value(9), 4.0);
    }

    #[test]
    fn test_build_vector_column_with_list_input() {
        let data_type = DataType::Vector { dimensions: 2 };
        let extractor = PropertyExtractor::new("test_vec", &data_type);

        let props = [
            Some(Value::List(vec![Value::Float(1.0), Value::Float(2.0)])),
            Some(Value::List(vec![Value::Int(3), Value::Int(4)])),
            Some(Value::Vector(vec![5.0, 6.0])),
        ];
        let deleted = [false, false, false];

        let arr_ref = extractor
            .build_column(3, &deleted, |i| props[i].as_ref())
            .unwrap();

        let arr = arr_ref
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();

        assert_eq!(arr.len(), 3);
        assert!(arr.is_valid(0));
        assert!(arr.is_valid(1));
        assert!(arr.is_valid(2));

        // Check values
        let child = arr
            .values()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert_eq!(child.value(0), 1.0);
        assert_eq!(child.value(1), 2.0);
        assert_eq!(child.value(2), 3.0);
        assert_eq!(child.value(3), 4.0);
        assert_eq!(child.value(4), 5.0);
        assert_eq!(child.value(5), 6.0);
    }

    #[test]
    fn test_build_binary_vector_column_roundtrip() {
        // A `BinaryVector(dim)` column is `FixedSizeList<UInt8, dim>`. Accepts a
        // native `BinaryVector` or a `List` of byte-ints, decodes back with type
        // fidelity as `Value::BinaryVector` (not a generic int list).
        let data_type = DataType::BinaryVector { dimensions: 3 };
        let extractor = PropertyExtractor::new("bits", &data_type);

        let props = [
            Some(Value::BinaryVector(vec![0x00, 0xFF, 0xA5])),
            Some(Value::List(vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(255),
            ])),
            None, // deleted
            None, // missing/null
        ];
        let deleted = [false, false, true, false];

        let arr_ref = extractor
            .build_column(4, &deleted, |i| props[i].as_ref())
            .unwrap();

        let arr = arr_ref
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(arr.len(), 4);
        assert!(arr.is_valid(0));
        assert!(arr.is_valid(1));
        // A deleted row has no value; `NOT NULL` columns are filled later.
        assert!(!arr.is_valid(2));
        assert!(!arr.is_valid(3)); // null row

        let child = arr.values().as_any().downcast_ref::<UInt8Array>().unwrap();
        assert_eq!(child.value(0), 0x00);
        assert_eq!(child.value(1), 0xFF);
        assert_eq!(child.value(2), 0xA5);
        assert_eq!(child.value(3), 1);
        assert_eq!(child.value(5), 255);

        // Read-back preserves type identity.
        assert_eq!(
            arrow_to_value(&arr_ref, 0, Some(&data_type)).unwrap(),
            Value::BinaryVector(vec![0x00, 0xFF, 0xA5])
        );
        assert_eq!(
            arrow_to_value(&arr_ref, 1, Some(&data_type)).unwrap(),
            Value::BinaryVector(vec![1, 2, 255])
        );
        assert_eq!(
            arrow_to_value(&arr_ref, 3, Some(&data_type)).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn test_build_binary_vector_column_wrong_length_fails_closed() {
        // A present, wrong-lane-count value must error at flush, not silently null.
        let data_type = DataType::BinaryVector { dimensions: 3 };
        let extractor = PropertyExtractor::new("bits", &data_type);
        let props = [Some(Value::BinaryVector(vec![1, 2]))]; // only 2 lanes
        let deleted = [false];
        let err = extractor
            .build_column(1, &deleted, |i| props[i].as_ref())
            .unwrap_err();
        assert!(err.to_string().contains("bits"), "got: {err}");
    }

    // Tests for multi-vector (ColBERT) `List<Vector>` columns (issue #96)

    #[test]
    fn test_build_multivector_list_column_roundtrip() {
        // A multi-vector property is `List<FixedSizeList<Float32, dim>>` with a
        // VARIABLE token count per row. Each token is a dense vector, so it reads
        // back with type fidelity as a `Value::List` of `Value::Vector` tokens
        // (parity with `SparseVector`/`Btic` — `FixedSizeList<Float32>` decodes to
        // `Value::Vector`, not a generic float list).
        let data_type = DataType::List(Box::new(DataType::Vector { dimensions: 3 }));
        let extractor = PropertyExtractor::new("tokens", &data_type);

        let props = [
            // row 0: two tokens
            Some(Value::List(vec![
                Value::Vector(vec![1.0, 2.0, 3.0]),
                Value::Vector(vec![4.0, 5.0, 6.0]),
            ])),
            // row 1: three tokens (different count -> exercises variable length)
            Some(Value::List(vec![
                Value::Vector(vec![7.0, 8.0, 9.0]),
                Value::Vector(vec![10.0, 11.0, 12.0]),
                Value::Vector(vec![13.0, 14.0, 15.0]),
            ])),
            // row 2: empty token set (present but zero tokens)
            Some(Value::List(vec![])),
            // row 3: deleted, missing property
            None,
        ];
        let deleted = [false, false, false, true];

        let arr_ref = extractor
            .build_column(4, &deleted, |i| props[i].as_ref())
            .unwrap();

        // Outer column is a variable-length list of fixed-size vectors.
        let outer = arr_ref.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(outer.len(), 4);
        assert!(outer.is_valid(0));
        assert!(outer.is_valid(1));
        assert!(outer.is_valid(2)); // empty-but-present row
        assert!(!outer.is_valid(3)); // deleted/missing -> null

        // Variable token counts survive.
        assert_eq!(outer.value(0).len(), 2);
        assert_eq!(outer.value(1).len(), 3);
        assert_eq!(outer.value(2).len(), 0);

        // Read back through the generic decoder; each token round-trips with type
        // fidelity as a `Value::Vector`.
        let row0 = arrow_to_value(arr_ref.as_ref(), 0, Some(&data_type)).unwrap();
        assert_eq!(
            row0,
            Value::List(vec![
                Value::Vector(vec![1.0, 2.0, 3.0]),
                Value::Vector(vec![4.0, 5.0, 6.0]),
            ])
        );

        let row1 = arrow_to_value(arr_ref.as_ref(), 1, Some(&data_type)).unwrap();
        let Value::List(tokens) = row1 else {
            panic!("row1 should decode to a list of tokens");
        };
        assert_eq!(tokens.len(), 3);
        assert_eq!(tokens[2], Value::Vector(vec![13.0, 14.0, 15.0]));
    }

    #[test]
    fn test_build_multivector_invalid_inner_tokens() {
        // A row with a wrong-dimension token fails the build (fail-closed, issue
        // #137) instead of silently nulling the token, and the error names the
        // property and the offending token index.
        let data_type = DataType::List(Box::new(DataType::Vector { dimensions: 2 }));
        let extractor = PropertyExtractor::new("tokens", &data_type);

        let props = [Some(Value::List(vec![
            Value::Vector(vec![1.0, 2.0]),      // valid
            Value::Vector(vec![9.0, 9.0, 9.0]), // wrong dim -> error
        ]))];
        let deleted = [false];

        let err = extractor
            .build_column(1, &deleted, |i| props[i].as_ref())
            .unwrap_err()
            .to_string();
        assert!(err.contains("'tokens'"), "message: {err}");
        assert!(err.contains("token 1"), "message: {err}");

        // A non-vector token fails too.
        let props = [Some(Value::List(vec![Value::String("nope".to_string())]))];
        let err = extractor
            .build_column(1, &deleted, |i| props[i].as_ref())
            .unwrap_err()
            .to_string();
        assert!(err.contains("token 0"), "message: {err}");
    }

    #[test]
    fn test_build_multivector_valid_tokens_and_null_rows() {
        // Happy path: valid tokens (both Vector and numeric-List form) build, a
        // missing/null value stays a legal null row, and an empty token list is a
        // legal empty multi-vector.
        let data_type = DataType::List(Box::new(DataType::Vector { dimensions: 2 }));
        let extractor = PropertyExtractor::new("tokens", &data_type);

        let props = [
            Some(Value::List(vec![
                Value::Vector(vec![1.0, 2.0]),
                Value::List(vec![Value::Float(3.0), Value::Float(4.0)]),
            ])),
            None,
            Some(Value::Null),
            Some(Value::List(vec![])),
        ];
        let deleted = [false; 4];

        let arr_ref = extractor
            .build_column(4, &deleted, |i| props[i].as_ref())
            .unwrap();
        let outer = arr_ref.as_any().downcast_ref::<ListArray>().unwrap();
        assert!(outer.is_valid(0));
        assert!(!outer.is_valid(1)); // absent -> null row
        assert!(!outer.is_valid(2)); // explicit Null -> null row
        assert!(outer.is_valid(3)); // empty multi-vector row
        let inner_row = outer.value(0);
        let inner = inner_row
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(inner.len(), 2);
        assert!(inner.is_valid(0));
        assert!(inner.is_valid(1));
        assert_eq!(outer.value(3).len(), 0);
    }

    #[test]
    fn test_build_vector_column_wrong_dims_is_error() {
        // Fail-closed flush for single dense vectors (issue #137): a wrong-dimension
        // value errors with the property name and row instead of becoming NULL.
        let data_type = DataType::Vector { dimensions: 3 };
        let extractor = PropertyExtractor::new("embedding", &data_type);

        let props = [
            Some(Value::Vector(vec![1.0, 2.0, 3.0])),
            Some(Value::Vector(vec![1.0, 2.0])),
        ];
        let deleted = [false; 2];

        let err = extractor
            .build_column(2, &deleted, |i| props[i].as_ref())
            .unwrap_err()
            .to_string();
        assert!(err.contains("'embedding'"), "message: {err}");
        assert!(err.contains("row 1"), "message: {err}");

        // Null rows and deleted rows still build fine.
        let props = [
            Some(Value::Vector(vec![1.0, 2.0, 3.0])),
            None,
            Some(Value::Null),
        ];
        let deleted = [false, false, true];
        let arr_ref = extractor
            .build_column(3, &deleted, |i| props[i].as_ref())
            .unwrap();
        let arr = arr_ref
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert!(arr.is_valid(0));
        assert!(!arr.is_valid(1));
    }

    /// A list of vectors is laid out by its Arrow type alone, as a declared
    /// one is (issue #96).
    #[test]
    fn a_multivector_is_built_from_its_arrow_type() {
        let value = Value::List(vec![Value::Vector(vec![1.0, 2.0])]);
        let dt = ArrowDataType::List(Arc::new(Field::new(
            "item",
            ArrowDataType::FixedSizeList(
                Arc::new(Field::new("item", ArrowDataType::Float32, true)),
                2,
            ),
            true,
        )));
        let array = values_to_array(std::slice::from_ref(&value), &dt).unwrap();
        assert_eq!(arrow_to_value(&array, 0, None).unwrap(), value);
    }

    /// An integer outside the 32 bits of an `Int32` is refused: it wrapped to
    /// another number once, and then became a null. A `Date` column holds the
    /// same 32 bits of days, but takes dates only and refuses every number.
    #[test]
    fn a_number_out_of_range_is_refused() {
        let date = |days_since_epoch| Value::Temporal(TemporalValue::Date { days_since_epoch });
        let int32 = |number| Value::Int(i64::from(number));
        let limits = [i32::MAX, i32::MIN, 42];
        let beyond = [i64::from(i32::MAX) + 1, i64::from(i32::MIN) - 1, i64::MAX];
        let numbers = limits.map(i64::from).into_iter().chain(beyond);
        for (declared, held, refused) in [
            (DataType::Int32, limits.map(int32), beyond.to_vec()),
            (DataType::Date, limits.map(date), numbers.collect()),
        ] {
            let extractor = PropertyExtractor::new("x", &declared);
            for value in held {
                let column = extractor
                    .build_column(1, &[false], |_| Some(&value))
                    .unwrap();
                assert_eq!(
                    arrow_to_value(column.as_ref(), 0, Some(&declared)).unwrap(),
                    value
                );
            }
            for number in refused {
                let value = Value::Int(number);
                let refused = extractor.build_column(1, &[false], |_| Some(&value));
                assert!(refused.is_err(), "{declared:?} {number}: {refused:?}");
            }
        }
    }
}

#[cfg(test)]
mod decode_failure_is_not_null {
    //! A blob that cannot be decoded must not read as `Value::Null`.
    //!
    //! `Value::Null` is a legal property value, so substituting it for a
    //! failed decode told the caller "this property is absent" when the truth
    //! was "this property could not be read". Every arm that can fail now
    //! returns `Err`; these pin that, because the failure mode is a wrong
    //! answer rather than a loud one and nothing else would catch a
    //! regression (#233 class, #215's sibling).

    use super::*;
    use arrow_array::{FixedSizeBinaryArray, LargeBinaryArray};

    /// A cell that does not decode is an error.
    ///
    /// It read as null once, and then as its bytes: a value of another type
    /// than was written, which `IS NULL` and every comparison took for data. A
    /// column of raw bytes is marked as one, so nothing legitimate is refused.
    #[test]
    fn a_blob_that_does_not_decode_is_an_error() {
        // 0xFF is not a valid CypherValue tag.
        let junk = vec![0xFFu8, 0x00, 0x01];
        let arr = LargeBinaryArray::from(vec![Some(junk.as_slice())]);
        let read = arrow_to_value(&arr, 0, None);
        assert!(read.is_err(), "{read:?}");
        // The same bytes in a marked column are those bytes.
        assert_eq!(
            arrow_to_value(&arr, 0, Some(&DataType::Bytes)).unwrap(),
            Value::Bytes(junk)
        );
    }

    /// An empty blob is still a genuine null — the control.
    ///
    /// Without this the test above would pass for a decoder that errored on
    /// everything, which would be a different defect.
    #[test]
    fn an_empty_blob_is_still_null() {
        let arr = LargeBinaryArray::from(vec![Some(&[][..])]);
        assert_eq!(arrow_to_value(&arr, 0, None).unwrap(), Value::Null);
    }

    /// A real value still decodes — the second control.
    #[test]
    fn a_valid_blob_still_decodes() {
        let encoded = uni_common::cypher_value_codec::encode(&Value::Int(7));
        let arr = LargeBinaryArray::from(vec![Some(encoded.as_slice())]);
        assert_eq!(arrow_to_value(&arr, 0, None).unwrap(), Value::Int(7));
    }

    /// A 24-byte BTIC interval that is not a valid encoding is an error.
    #[test]
    fn a_corrupt_btic_interval_is_an_error() {
        let arr = FixedSizeBinaryArray::try_from_iter([[0xFFu8; 24]].into_iter())
            .expect("fixed size binary");
        let err = arrow_to_value(&arr, 0, None)
            .expect_err("a corrupt BTIC interval must not decode to Null");
        assert!(
            err.to_string().contains("BTIC decode failed"),
            "unexpected error: {err}"
        );
    }

    /// An Arrow type with no decoder arm is an error, not a null.
    ///
    /// This is the arm whose own comment recorded that it had hidden a missing
    /// `LargeUtf8` decoder — "a silent wrong answer if the column holds real
    /// data" — and shipped anyway.
    #[test]
    fn an_undecodable_arrow_type_is_an_error() {
        let arr = arrow_array::Decimal128Array::from(vec![Some(5i128)]);
        let err = arrow_to_value(&arr, 0, None)
            .expect_err("an Arrow type with no decoder arm must not read as Null");
        assert!(
            err.to_string()
                .contains("no value for a cell of Arrow type")
        );
    }
}
