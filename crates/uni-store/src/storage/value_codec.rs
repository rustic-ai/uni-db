// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Reads the stored column of a declared property.
//!
//! [`uni_common::arrow_value`] does the conversion; this adds the CRDT decode
//! mode a caller names, and a bound on how deep a declared type nests.

use anyhow::{Result, anyhow};
use arrow_array::Array;
use arrow_schema::DataType as ArrowType;
use uni_common::DataType;
use uni_common::arrow_value::{CellType, CrdtCodec, cell_to_value};

use super::arrow_convert::{crdt_to_value, crdt_value_to_msgpack};

/// Controls how CRDT decode errors are handled; defined in `uni_crdt`.
///
/// `Strict` returns a typed error. `Lenient` quarantines: it logs and returns
/// the stored value unchanged (as generic JSON), or `Null` when the bytes do
/// not parse at all. It never fabricates a value: substituting a default
/// `GCounter` made an unreadable CRDT indistinguishable from a counter
/// standing at 0 (#233).
pub use uni_crdt::CrdtDecodeMode;

/// Maximum recursion depth for nested List/Map decoding to prevent stack overflow.
/// Issue #62: Added to prevent stack overflow from deeply nested structures.
pub const MAX_DECODE_DEPTH: usize = 32;

/// Whether a property declared `declared` is, or once was, stored as `column`.
fn is_stored_as(declared: &DataType, column: &ArrowType) -> bool {
    match declared {
        DataType::String => matches!(column, ArrowType::Utf8 | ArrowType::LargeUtf8),
        DataType::Int32 | DataType::Int64 => column.is_signed_integer(),
        DataType::Float32 | DataType::Float64 => column.is_floating(),
        DataType::Bool => matches!(column, ArrowType::Boolean),
        DataType::Date => matches!(column, ArrowType::Date32),
        DataType::Timestamp => matches!(column, ArrowType::Timestamp(_, _)),
        DataType::DateTime => {
            matches!(column, ArrowType::Struct(_) | ArrowType::Timestamp(_, _))
        }
        DataType::Time => matches!(column, ArrowType::Struct(_) | ArrowType::Time64(_)),
        DataType::Duration | DataType::CypherValue | DataType::Bytes => {
            matches!(column, ArrowType::LargeBinary)
        }
        DataType::Crdt(_) => matches!(column, ArrowType::Binary),
        DataType::Btic => matches!(column, ArrowType::FixedSizeBinary(_)),
        DataType::Point(_) | DataType::SparseVector { .. } => {
            matches!(column, ArrowType::Struct(_))
        }
        DataType::Vector { .. } | DataType::BinaryVector { .. } => {
            matches!(column, ArrowType::FixedSizeList(_, _))
        }
        DataType::List(_) | DataType::Map(_, _) => matches!(column, ArrowType::List(_)),
        // A type added later: its column is read by its Arrow type alone.
        _ => true,
    }
}

/// Decodes the cell in `row` of a column declared `data_type`.
///
/// Nothing on the way is a `serde_json::Value`, which holds neither a NaN nor
/// a temporal value: a non-finite float read back as null through one (#228).
///
/// # Errors
///
/// Fails if the cell does not decode, if `col` is no column of that type, if `data_type` nests deeper than
/// [`MAX_DECODE_DEPTH`], and for an unreadable CRDT under
/// [`CrdtDecodeMode::Strict`].
pub fn decode_column_value(
    col: &dyn Array,
    data_type: &DataType,
    row: usize,
    crdt_mode: CrdtDecodeMode,
) -> Result<uni_common::Value> {
    if !is_stored_as(data_type, col.data_type()) {
        return Err(anyhow!(
            "a property declared {data_type:?} is stored in a column of Arrow type {}",
            col.data_type()
        ));
    }
    let mut inner = data_type;
    let mut depth = 0;
    while let DataType::List(next) | DataType::Map(_, next) = inner {
        inner = next;
        depth += 1;
        if depth > MAX_DECODE_DEPTH {
            return Err(anyhow!("decode depth exceeded (max {})", MAX_DECODE_DEPTH));
        }
    }
    let crdt = CrdtCodec {
        read: match crdt_mode {
            CrdtDecodeMode::Strict => {
                |bytes| crdt_to_value(uni_crdt::decode_with_mode(bytes, CrdtDecodeMode::Strict))
            }
            CrdtDecodeMode::Lenient => {
                |bytes| crdt_to_value(uni_crdt::decode_with_mode(bytes, CrdtDecodeMode::Lenient))
            }
        },
        write: crdt_value_to_msgpack,
    };
    Ok(cell_to_value(
        col,
        row,
        CellType::declared(data_type, crdt),
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::BinaryArray;
    use arrow_array::builder::{Int64Builder, StringBuilder};
    use uni_common::{TemporalValue, Value};

    /// A CRDT that cannot be decoded must not read as a zero-valued counter.
    ///
    /// #233 Tier 1. `Lenient` substituted `Crdt::GCounter(GCounter::new())`,
    /// which serializes to a counter standing at 0. A caller could not tell
    /// that apart from a genuine 0, so an unreadable ORSet, LWWRegister or
    /// PNCounter silently became "count = 0" — a wrong value of the wrong
    /// type, on the only path that uses `Lenient` (`delta.rs`).
    #[test]
    fn lenient_crdt_decode_failure_reads_as_null_not_a_zero_counter() {
        use uni_common::core::schema::CrdtType;

        let array = BinaryArray::from(vec![&b"not-valid-msgpack"[..]]);
        let dt = DataType::Crdt(CrdtType::GCounter);

        let val = decode_column_value(&array, &dt, 0, CrdtDecodeMode::Lenient)
            .expect("lenient decode still yields a value rather than an error");

        assert_eq!(
            val,
            Value::Null,
            "an undecodable CRDT must read as Null, not as a fabricated default"
        );

        // The specific regression: the old fallback produced a GCounter whose
        // rendering carries a zero count. Assert the shape is gone, so this
        // test fails if the substitution is ever restored.
        let rendered = val.to_string();
        assert!(
            !rendered.contains("GCounter"),
            "must not fabricate a GCounter, got {rendered}"
        );
    }

    /// Strict mode keeps propagating the same failure as an error.
    #[test]
    fn strict_crdt_decode_failure_is_an_error() {
        use uni_common::core::schema::CrdtType;

        let array = BinaryArray::from(vec![&b"not-valid-msgpack"[..]]);
        let dt = DataType::Crdt(CrdtType::GCounter);

        assert!(
            decode_column_value(&array, &dt, 0, CrdtDecodeMode::Strict).is_err(),
            "strict mode must surface an undecodable CRDT"
        );
    }

    #[test]
    fn test_decode_string() {
        let mut builder = StringBuilder::new();
        builder.append_value("hello");
        builder.append_value("world");
        let array = builder.finish();

        let val =
            decode_column_value(&array, &DataType::String, 0, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::String("hello".to_string()));

        let val =
            decode_column_value(&array, &DataType::String, 1, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::String("world".to_string()));
    }

    #[test]
    fn test_decode_int64() {
        let mut builder = Int64Builder::new();
        builder.append_value(42);
        builder.append_value(-100);
        let array = builder.finish();

        let val = decode_column_value(&array, &DataType::Int64, 0, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::from(serde_json::json!(42)));

        let val = decode_column_value(&array, &DataType::Int64, 1, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::from(serde_json::json!(-100)));
    }

    #[test]
    fn test_decode_json() {
        use arrow_array::builder::LargeBinaryBuilder;

        // Encode JSON values with the CypherValue codec (the LargeBinary storage format)
        let mut builder = LargeBinaryBuilder::new();

        let obj_cv = {
            let val: uni_common::Value = serde_json::json!({"key": "value"}).into();
            uni_common::cypher_value_codec::encode(&val)
        };
        builder.append_value(&obj_cv);

        let null_cv = uni_common::cypher_value_codec::encode(&Value::Null);
        builder.append_value(&null_cv);

        let text_cv =
            uni_common::cypher_value_codec::encode(&Value::String("plain text".to_string()));
        builder.append_value(&text_cv);

        let array = builder.finish();

        let val =
            decode_column_value(&array, &DataType::CypherValue, 0, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::from(serde_json::json!({"key": "value"})));

        let val =
            decode_column_value(&array, &DataType::CypherValue, 1, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::Null);

        let val =
            decode_column_value(&array, &DataType::CypherValue, 2, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::String("plain text".to_string()));
    }

    #[test]
    fn test_decode_bool() {
        use arrow_array::builder::BooleanBuilder;
        let mut builder = BooleanBuilder::new();
        builder.append_value(true);
        builder.append_value(false);
        let array = builder.finish();

        let val = decode_column_value(&array, &DataType::Bool, 0, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::from(serde_json::json!(true)));

        let val = decode_column_value(&array, &DataType::Bool, 1, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::from(serde_json::json!(false)));
    }

    #[test]
    fn test_decode_float64() {
        use arrow_array::builder::Float64Builder;
        let mut builder = Float64Builder::new();
        builder.append_value(3.25);
        builder.append_value(-0.5);
        let array = builder.finish();

        let val =
            decode_column_value(&array, &DataType::Float64, 0, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::from(serde_json::json!(3.25)));

        let val =
            decode_column_value(&array, &DataType::Float64, 1, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::from(serde_json::json!(-0.5)));
    }

    #[test]
    fn test_decode_int32() {
        use arrow_array::builder::Int32Builder;
        let mut builder = Int32Builder::new();
        builder.append_value(42);
        builder.append_value(-1);
        let array = builder.finish();

        let val = decode_column_value(&array, &DataType::Int32, 0, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::from(serde_json::json!(42)));

        let val = decode_column_value(&array, &DataType::Int32, 1, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::from(serde_json::json!(-1)));
    }

    #[test]
    fn test_decode_float32() {
        use arrow_array::builder::Float32Builder;
        let mut builder = Float32Builder::new();
        builder.append_value(1.5);
        let array = builder.finish();

        let val =
            decode_column_value(&array, &DataType::Float32, 0, CrdtDecodeMode::Strict).unwrap();
        // Float32 has limited precision so compare approximately
        let f = val.as_f64().unwrap();
        assert!((f - 1.5).abs() < 0.001);
    }

    #[test]
    fn test_decode_vector() {
        use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
        let values_builder = Float32Builder::new();
        let mut builder = FixedSizeListBuilder::new(values_builder, 3);
        builder.values().append_value(1.0);
        builder.values().append_value(2.0);
        builder.values().append_value(3.0);
        builder.append(true);
        let array = builder.finish();

        let val = decode_column_value(
            &array,
            &DataType::Vector { dimensions: 3 },
            0,
            CrdtDecodeMode::Strict,
        )
        .unwrap();
        assert_eq!(val, Value::Vector(vec![1.0, 2.0, 3.0]));
    }

    #[test]
    fn test_decode_date() {
        use arrow_array::builder::Date32Builder;
        let mut builder = Date32Builder::new();
        // 2021-01-01 = 18628 days since epoch
        builder.append_value(18628);
        let array = builder.finish();

        let val = decode_column_value(&array, &DataType::Date, 0, CrdtDecodeMode::Strict).unwrap();
        let days_since_epoch = 18628;
        assert_eq!(
            val,
            Value::Temporal(TemporalValue::Date { days_since_epoch })
        );
    }

    #[test]
    fn test_decode_date_null() {
        use arrow_array::builder::Date32Builder;
        let mut builder = Date32Builder::new();
        builder.append_null();
        let array = builder.finish();

        let val = decode_column_value(&array, &DataType::Date, 0, CrdtDecodeMode::Strict).unwrap();
        assert_eq!(val, Value::Null);
    }

    #[test]
    fn test_decode_list_of_strings() {
        use arrow_array::builder::{ListBuilder, StringBuilder};
        let values_builder = StringBuilder::new();
        let mut builder = ListBuilder::new(values_builder);
        builder.values().append_value("a");
        builder.values().append_value("b");
        builder.values().append_value("c");
        builder.append(true);
        let array = builder.finish();

        let val = decode_column_value(
            &array,
            &DataType::List(Box::new(DataType::String)),
            0,
            CrdtDecodeMode::Strict,
        )
        .unwrap();
        assert_eq!(val, Value::from(serde_json::json!(["a", "b", "c"])));
    }

    #[test]
    fn test_decode_list_of_ints() {
        use arrow_array::builder::{Int64Builder, ListBuilder};
        let values_builder = Int64Builder::new();
        let mut builder = ListBuilder::new(values_builder);
        builder.values().append_value(1);
        builder.values().append_value(2);
        builder.values().append_value(3);
        builder.append(true);
        let array = builder.finish();

        let val = decode_column_value(
            &array,
            &DataType::List(Box::new(DataType::Int64)),
            0,
            CrdtDecodeMode::Strict,
        )
        .unwrap();
        assert_eq!(val, Value::from(serde_json::json!([1, 2, 3])));
    }

    #[test]
    fn test_decode_list_null() {
        use arrow_array::builder::{Int64Builder, ListBuilder};
        let values_builder = Int64Builder::new();
        let mut builder = ListBuilder::new(values_builder);
        builder.append_null();
        let array = builder.finish();

        let val = decode_column_value(
            &array,
            &DataType::List(Box::new(DataType::Int64)),
            0,
            CrdtDecodeMode::Strict,
        )
        .unwrap();
        assert_eq!(val, Value::Null);
    }

    #[test]
    fn a_column_of_another_type_is_refused() {
        // A physically wrong column (text) declared as a point is an error: it
        // read as null, as a point never written does.
        use uni_common::core::schema::PointType;
        let mut builder = StringBuilder::new();
        builder.append_value("test");
        let array = builder.finish();

        let point = DataType::Point(PointType::Geographic);
        let read = decode_column_value(&array, &point, 0, CrdtDecodeMode::Strict);
        assert!(read.is_err(), "{read:?}");
    }

    #[test]
    fn test_point_struct_roundtrip() {
        // A geographic Point encoded via the storage builder must decode back to
        // the `Value::Map` shape `point(...)` produces (previously it errored on
        // write and decoded to Null).
        use std::collections::HashMap;
        use uni_common::core::schema::PointType;

        let point = Value::Map(HashMap::from([
            ("type".to_string(), Value::String("Point".into())),
            ("crs".to_string(), Value::String("WGS84".into())),
            ("latitude".to_string(), Value::Float(51.5)),
            ("longitude".to_string(), Value::Float(-0.12)),
        ]));

        let arr = crate::storage::arrow_convert::values_to_array(
            &[point.clone(), Value::Null],
            &DataType::Point(PointType::Geographic).to_arrow(),
        )
        .unwrap();

        let decoded = decode_column_value(
            &arr,
            &DataType::Point(PointType::Geographic),
            0,
            CrdtDecodeMode::Strict,
        )
        .unwrap();
        assert_eq!(decoded, point);

        // Row 1 was Null → the struct slot is null → decodes back to Null.
        let decoded_null = decode_column_value(
            &arr,
            &DataType::Point(PointType::Geographic),
            1,
            CrdtDecodeMode::Strict,
        )
        .unwrap();
        assert_eq!(decoded_null, Value::Null);
    }
}
