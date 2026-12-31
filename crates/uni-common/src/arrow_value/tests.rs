// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What goes into a column comes out of it, for every type and every value.
//!
//! The oracle is the pair [`DataType::stores_as_is`] and
//! [`DataType::declared_form`]: a value the first admits reads back as the
//! second says, to the bit, and any other value is refused.

use std::collections::HashMap;
use std::sync::Arc;

use proptest::prelude::*;

use super::*;
use crate::core::schema::raw_bytes_field_metadata;

/// Whether two values are the same, of the same type and to the bit.
fn same(a: &Value, b: &Value) -> bool {
    let floats = |x: &[f32], y: &[f32]| {
        x.len() == y.len()
            && x.iter()
                .zip(y)
                .all(|(x, y)| x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan()))
    };
    match (a, b) {
        (Value::Float(x), Value::Float(y)) => {
            x.to_bits() == y.to_bits() || (x.is_nan() && y.is_nan())
        }
        (Value::Vector(x), Value::Vector(y)) => floats(x, y),
        (
            Value::SparseVector {
                indices: i,
                values: x,
            },
            Value::SparseVector {
                indices: j,
                values: y,
            },
        ) => i == j && floats(x, y),
        (Value::List(x), Value::List(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(x, y)| same(x, y))
        }
        (Value::Map(x), Value::Map(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
        }
        _ => std::mem::discriminant(a) == std::mem::discriminant(b) && a == b,
    }
}

/// The field of a stored property of this type.
fn column_of(declared: &DataType) -> Field {
    let field = Field::new("p", declared.to_arrow(), true);
    if matches!(declared, DataType::Bytes) {
        field.with_metadata(raw_bytes_field_metadata())
    } else {
        field
    }
}

fn float() -> impl Strategy<Value = f64> {
    prop_oneof![
        any::<f64>(),
        any::<f32>().prop_map(f64::from),
        Just(-0.0),
        Just(f64::NAN),
        Just(f64::INFINITY),
        Just(f64::MIN),
        Just(16_777_217.0),
    ]
}

fn int() -> impl Strategy<Value = i64> {
    prop_oneof![
        any::<i64>(),
        any::<i32>().prop_map(i64::from),
        0..256_i64,
        Just(i64::MIN),
        Just(i64::MAX),
        Just(i64::from(i32::MAX) + 1),
        Just(i64::from(i32::MIN) - 1),
        Just((1 << 53) + 1),
    ]
}

fn temporal() -> impl Strategy<Value = Value> {
    let zone = prop_oneof![
        Just(None),
        Just(Some("UTC".to_owned())),
        Just(Some("Europe/Paris".to_owned()))
    ];
    prop_oneof![
        any::<i32>().prop_map(|days_since_epoch| TemporalValue::Date { days_since_epoch }),
        (0..86_400_000_000_000_i64).prop_map(|nanos_since_midnight| TemporalValue::LocalTime {
            nanos_since_midnight
        }),
        (0..86_400_000_000_000_i64, -64_800..=64_800).prop_map(
            |(nanos_since_midnight, offset_seconds)| TemporalValue::Time {
                nanos_since_midnight,
                offset_seconds
            }
        ),
        int().prop_map(|nanos_since_epoch| TemporalValue::LocalDateTime { nanos_since_epoch }),
        (int(), -64_800..=64_800, zone).prop_map(
            |(nanos_since_epoch, offset_seconds, timezone_name)| TemporalValue::DateTime {
                nanos_since_epoch,
                offset_seconds,
                timezone_name
            }
        ),
        (int(), int(), int()).prop_map(|(months, days, nanos)| TemporalValue::Duration {
            months,
            days,
            nanos
        }),
        (-1_000_000..0_i64, 1..1_000_000_i64).prop_map(|(lo, hi)| TemporalValue::Btic {
            lo,
            hi,
            meta: 0
        }),
    ]
    .prop_map(Value::Temporal)
}

fn text() -> impl Strategy<Value = Value> {
    prop_oneof![
        ".{0,8}",
        Just("123".to_owned()),
        Just("[1,2]".to_owned()),
        Just("{\"a\":1}".to_owned()),
        Just("2024-01-01".to_owned()),
        Just("2024-01-01T00:00:00+01:00".to_owned()),
        Just("2024-03/2024-06".to_owned()),
        Just("9999-01-01T00:00:00Z".to_owned()),
    ]
    .prop_map(Value::String)
}

/// Maps near the shape of a point, whole or not.
fn point() -> impl Strategy<Value = Value> {
    let coordinate = || prop_oneof![float().prop_map(Value::Float), int().prop_map(Value::Int)];
    let part = |key: &'static str| {
        proptest::option::weighted(0.6, coordinate()).prop_map(move |v| (key, v))
    };
    let whole = |keys: [&'static str; 2]| {
        [coordinate(), coordinate()].prop_map(move |[a, b]| {
            Value::Map(HashMap::from([
                (keys[0].to_owned(), a),
                (keys[1].to_owned(), b),
                ("crs".to_owned(), Value::String("EPSG:1".to_owned())),
            ]))
        })
    };
    prop_oneof![
        whole(["x", "y"]),
        whole(["latitude", "longitude"]),
        (part("x"), part("y"), part("z"), part("latitude")).prop_map(|(a, b, c, d)| {
            Value::Map(
                [a, b, c, d]
                    .into_iter()
                    .filter_map(|(k, v)| Some((k.to_owned(), v?)))
                    .collect(),
            )
        }),
    ]
}

/// Any value a property may be given.
fn value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        int().prop_map(Value::Int),
        float().prop_map(Value::Float),
        text(),
        proptest::collection::vec(any::<u8>(), 0..5).prop_map(Value::Bytes),
        proptest::collection::vec(any::<f32>(), 0..4).prop_map(Value::Vector),
        proptest::collection::vec(any::<u8>(), 0..4).prop_map(Value::BinaryVector),
        proptest::collection::vec(any::<f32>(), 0..4).prop_map(|values| Value::SparseVector {
            indices: (0..values.len() as u32).map(|i| i * 3).collect(),
            values,
        }),
        temporal(),
        point(),
    ];
    leaf.prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..4).prop_map(Value::List),
            proptest::collection::hash_map("[a-c]|key|value|_vid|nodes", inner, 0..4)
                .prop_map(Value::Map),
        ]
    })
}

/// Every declared type but a CRDT, whose codec is not in this crate.
fn declared() -> impl Strategy<Value = DataType> {
    let leaf = prop_oneof![
        Just(DataType::String),
        Just(DataType::Int32),
        Just(DataType::Int64),
        Just(DataType::Float32),
        Just(DataType::Float64),
        Just(DataType::Bool),
        Just(DataType::Timestamp),
        Just(DataType::Date),
        Just(DataType::Time),
        Just(DataType::DateTime),
        Just(DataType::Duration),
        Just(DataType::CypherValue),
        Just(DataType::Bytes),
        Just(DataType::Point(PointType::Geographic)),
        Just(DataType::Point(PointType::Cartesian2D)),
        Just(DataType::Point(PointType::Cartesian3D)),
        Just(DataType::Vector { dimensions: 2 }),
        Just(DataType::SparseVector { dimensions: 64 }),
        Just(DataType::BinaryVector { dimensions: 2 }),
        Just(DataType::Btic),
    ];
    leaf.prop_recursive(2, 6, 1, |inner| {
        prop_oneof![
            inner.clone().prop_map(|t| DataType::List(Box::new(t))),
            inner.prop_map(|t| DataType::Map(Box::new(DataType::String), Box::new(t))),
        ]
    })
}

/// Of the values proptest makes up, few are of a given type: this makes more.
fn value_for(declared: &DataType) -> BoxedStrategy<Value> {
    let own = match declared {
        DataType::String | DataType::Btic => text().boxed(),
        DataType::Int32 | DataType::Int64 => int().prop_map(Value::Int).boxed(),
        DataType::Float32 | DataType::Float64 => float().prop_map(Value::Float).boxed(),
        DataType::Date | DataType::Time | DataType::DateTime | DataType::Duration => {
            temporal().boxed()
        }
        DataType::Timestamp => prop_oneof![temporal(), text(), int().prop_map(Value::Int)].boxed(),
        DataType::Point(_) => point().boxed(),
        DataType::Vector { .. } | DataType::BinaryVector { .. } => prop_oneof![
            any::<[f32; 2]>().prop_map(|v| Value::Vector(v.to_vec())),
            any::<[u8; 2]>().prop_map(|v| Value::BinaryVector(v.to_vec())),
            [int(), int()].prop_map(|v| Value::List(v.map(Value::Int).to_vec())),
        ]
        .boxed(),
        DataType::List(inner) => proptest::collection::vec(value_for(inner), 0..4)
            .prop_map(Value::List)
            .boxed(),
        DataType::Map(_, inner) => proptest::collection::hash_map("[a-c]", value_for(inner), 0..4)
            .prop_map(Value::Map)
            .boxed(),
        _ => value().boxed(),
    };
    prop_oneof![4 => own, 1 => value()].boxed()
}

proptest! {
    // Miri interprets every case: thousands of them take hours there.
    #![proptest_config(ProptestConfig::with_cases(if cfg!(miri) { 4 } else { 4096 }))]

    /// A declared column keeps what its type admits and refuses the rest.
    #[test]
    fn a_declared_column_keeps_or_refuses(
        (declared, value) in declared().prop_flat_map(|t| {
            let values = value_for(&t);
            (Just(t), values)
        })
    ) {
        let field = column_of(&declared);
        let encoded = encode_column(&[None, Some(&value)], &field, CrdtCodec::NONE);
        if !declared.stores_as_is(&value) {
            // The write path refuses it before a column is built. The column
            // must not change it either: it refuses the value too, or, being
            // tagged, keeps it.
            if let Ok(column) = encoded {
                let got = cell_to_value(&column, 1, CellType::declared(&declared, CrdtCodec::NONE))?;
                // The text of a date, which the write path parses.
                let dates = [DataType::Date, DataType::List(Box::new(DataType::Date))];
                prop_assert!(
                    same(&got, &value)
                        || same(&got, &declared.declared_form(value.clone()))
                        || dates.contains(&declared),
                    "{declared:?} took {value:?} as {got:?}"
                );
            }
            return Ok(());
        }
        let column = encoded.map_err(|e| TestCaseError::fail(format!("{declared:?}: {e}")))?;
        prop_assert_eq!(column.data_type(), field.data_type());
        prop_assert!(column.is_null(0));
        prop_assert_eq!(column.is_null(1), value.is_null());
        let want = declared.declared_form(value);
        for cell in [
            CellType::declared(&declared, CrdtCodec::NONE),
            CellType::engine(&field, CrdtCodec::NONE),
        ] {
            let got = cell_to_value(&column, 1, cell)?;
            prop_assert!(same(&got, &want), "{declared:?}: {want:?} came back as {got:?}");
        }
        // What is read back is written again as it is.
        prop_assert!(same(&declared.declared_form(want.clone()), &want));
        prop_assert!(declared.stores_as_is(&want));
    }

    /// A column of any value keeps every one, and a null as a null cell.
    #[test]
    fn a_tagged_column_keeps_every_value(value in value()) {
        let field = Field::new("p", ArrowType::LargeBinary, true);
        let column = encode_column(&[Some(&value)], &field, CrdtCodec::NONE)?;
        prop_assert_eq!(column.is_null(0), value.is_null());
        for cell in [CellType::tagged(CrdtCodec::NONE), CellType::argument()] {
            let got = cell_to_value(&column, 0, cell)?;
            prop_assert!(same(&got, &value), "{value:?} came back as {got:?}");
        }
    }

    /// Bytes that are no encoded value are an error or a value, never a panic.
    #[test]
    fn any_bytes_decode_or_fail(bytes in proptest::collection::vec(any::<u8>(), 0..32)) {
        let column = LargeBinaryArray::from(vec![Some(bytes.as_slice())]);
        let _ = cell_to_value(&column, 0, CellType::tagged(CrdtCodec::NONE));
        let raw = Field::new("p", ArrowType::LargeBinary, true)
            .with_metadata(raw_bytes_field_metadata());
        let got = cell_to_value(&column, 0, CellType::engine(&raw, CrdtCodec::NONE))?;
        prop_assert_eq!(got, Value::Bytes(bytes));
    }
}

/// A list is no vector for having enough numbers at its start.
#[test]
fn a_vector_column_refuses_a_list_with_more_than_numbers() {
    let (zero, text) = (Value::Int(0), Value::String(String::new()));
    let vector = DataType::Vector { dimensions: 2 };
    let binary = DataType::BinaryVector { dimensions: 2 };
    for declared in [vector, binary] {
        let field = column_of(&declared);
        let encode = |items: &[&Value]| {
            let list = Value::List(items.iter().map(|v| (*v).clone()).collect());
            encode_column(&[Some(&list)], &field, CrdtCodec::NONE)
        };
        assert!(encode(&[&zero, &zero]).is_ok(), "{declared:?}");
        for items in [
            &[&zero, &zero, &text][..],
            &[&zero, &zero, &Value::Null],
            &[&zero, &text, &zero],
            &[&zero, &zero, &zero],
        ] {
            assert!(encode(items).is_err(), "{declared:?} took {items:?}");
        }
    }
}

/// What the engine's own columns of elements look like.
fn element_fields(ids: &[&str]) -> Fields {
    let mut fields: Vec<Field> = ids
        .iter()
        .map(|id| match *id {
            "_labels" => Field::new(
                "_labels",
                ArrowType::List(Arc::new(Field::new("item", ArrowType::Utf8, true))),
                true,
            ),
            "_type_name" => Field::new("_type_name", ArrowType::Utf8, true),
            id => Field::new(id, ArrowType::UInt64, true),
        })
        .collect();
    fields.push(Field::new("properties", ArrowType::LargeBinary, true));
    fields.into()
}

fn path() -> (Field, Value) {
    use crate::core::id::{Eid, Vid};
    use crate::value::{Edge, Node};

    let list = |name: &str, fields: Fields| {
        let item = Field::new("item", ArrowType::Struct(fields), true);
        Field::new(name, ArrowType::List(Arc::new(item)), true)
    };
    let fields = Fields::from(vec![
        list("nodes", element_fields(&["_vid", "_labels"])),
        list(
            "relationships",
            element_fields(&["_eid", "_type_name", "_src", "_dst"]),
        ),
    ]);
    let node = |id: u64| Node {
        vid: Vid::from(id),
        labels: vec!["A".to_owned()],
        properties: HashMap::from([("w".to_owned(), Value::Float(f64::NAN))]),
    };
    let path = Path {
        // An id of a virtual element has the highest bit set.
        nodes: vec![node(1), node(1 << 63)],
        edges: vec![Edge {
            eid: Eid::from(7),
            edge_type: "R".to_owned(),
            src: Vid::from(1),
            dst: Vid::from(1 << 63),
            properties: HashMap::new(),
        }],
    };
    (
        Field::new("p", ArrowType::Struct(fields), true),
        Value::Path(path),
    )
}

/// An element keeps its identity, labels and properties in a struct column.
#[test]
fn a_path_keeps_its_elements() {
    let (field, path) = path();
    let column = encode_column(&[Some(&path), None], &field, CrdtCodec::NONE).unwrap();
    let cell = CellType::engine(&field, CrdtCodec::NONE);
    let read = cell_to_value(&column, 0, cell).unwrap();
    let (Value::Path(got), Value::Path(want)) = (&read, &path) else {
        panic!("{read:?}");
    };
    // `==` compares identities only.
    for (got, want) in got.nodes.iter().zip(&want.nodes) {
        assert_eq!((got.vid, &got.labels), (want.vid, &want.labels));
        assert_eq!(got.properties, want.properties);
    }
    assert_eq!(got.nodes.len(), want.nodes.len());
    assert_eq!(got.edges.len(), 1);
    let (got, want) = (&got.edges[0], &want.edges[0]);
    assert_eq!(
        (got.eid, &got.edge_type, got.src, got.dst, &got.properties),
        (
            want.eid,
            &want.edge_type,
            want.src,
            want.dst,
            &want.properties
        )
    );
    assert_eq!(cell_to_value(&column, 1, cell).unwrap(), Value::Null);
}

/// Keys alone do not make a map a path.
#[test]
fn a_map_that_spells_a_path_is_a_map() {
    let ints = |xs: &[i64]| Value::List(xs.iter().copied().map(Value::Int).collect());
    let map = Value::Map(HashMap::from([
        ("nodes".to_owned(), ints(&[1])),
        ("relationships".to_owned(), ints(&[2])),
    ]));
    let list = |name: &str| {
        let item = Field::new("item", ArrowType::Int64, true);
        Field::new(name, ArrowType::List(Arc::new(item)), true)
    };
    let fields = Fields::from(vec![list("nodes"), list("relationships")]);
    let field = Field::new("p", ArrowType::Struct(fields), true);
    let column = encode_column(&[Some(&map)], &field, CrdtCodec::NONE).unwrap();
    let got = cell_to_value(&column, 0, CellType::engine(&field, CrdtCodec::NONE)).unwrap();
    assert!(same(&got, &map), "{got:?}");
}

/// A map with a key a record has no field for is refused, not cut down.
#[test]
fn a_record_refuses_an_unknown_key() {
    let fields = Fields::from(vec![Field::new("a", ArrowType::Int64, true)]);
    let field = Field::new("p", ArrowType::Struct(fields), true);
    let map = |keys: &[&str]| {
        Value::Map(
            keys.iter()
                .map(|k| ((*k).to_owned(), Value::Int(1)))
                .collect(),
        )
    };
    assert!(encode_column(&[Some(&map(&["a"]))], &field, CrdtCodec::NONE).is_ok());
    let error = encode_column(&[Some(&map(&["a", "b"]))], &field, CrdtCodec::NONE).unwrap_err();
    assert!(matches!(error, UniError::Type { .. }), "{error}");
}

/// The numbers of other Arrow types, which plugins and files bring.
#[test]
fn every_arrow_number_and_time_is_read_or_refused() {
    let read =
        |array: ArrayRef| cell_to_value(&array, 0, CellType::argument()).map_err(|e| e.to_string());
    let int = |i: i64| Ok(Value::Int(i));
    assert_eq!(
        read(Arc::new(PrimitiveArray::<UInt8Type>::from(vec![255]))),
        int(255)
    );
    assert_eq!(
        read(Arc::new(PrimitiveArray::<Int8Type>::from(vec![-128]))),
        int(-128)
    );
    assert_eq!(
        read(Arc::new(PrimitiveArray::<UInt64Type>::from(vec![1 << 62]))),
        int(1 << 62)
    );
    // Past the integers: refused, not a float or a negative number.
    assert!(read(Arc::new(PrimitiveArray::<UInt64Type>::from(vec![u64::MAX]))).is_err());
    assert!(
        read(Arc::new(PrimitiveArray::<TimestampSecondType>::from(vec![
            i64::MAX
        ])))
        .is_err()
    );
    assert!(
        read(Arc::new(
            PrimitiveArray::<arrow_array::types::Decimal128Type>::from(vec![1])
        ))
        .is_err()
    );
    assert_eq!(
        read(Arc::new(PrimitiveArray::<Time32MillisecondType>::from(
            vec![1]
        ))),
        Ok(local_time(1_000_000))
    );
    assert_eq!(
        read(Arc::new(PrimitiveArray::<DurationMillisecondType>::from(
            vec![-1]
        ))),
        Ok(duration(0, 0, -1_000_000))
    );
    assert_eq!(
        read(Arc::new(PrimitiveArray::<Date64Type>::from(vec![-1]))),
        Ok(date(-1))
    );
}

/// A timestamp is stored in the unit of its column, and keeps the start of
/// that unit, before 1970 too.
#[test]
fn a_timestamp_has_the_unit_of_its_column() {
    let value = Value::Temporal(TemporalValue::LocalDateTime {
        nanos_since_epoch: -1_500_000_001,
    });
    for (unit, want) in [
        (TimeUnit::Second, -2),
        (TimeUnit::Millisecond, -1_501),
        (TimeUnit::Microsecond, -1_500_001),
        (TimeUnit::Nanosecond, -1_500_000_001),
    ] {
        let timestamp = ArrowType::Timestamp(unit, None);
        let field = Field::new("p", timestamp.clone(), true);
        let column = encode_column(&[Some(&value)], &field, CrdtCodec::NONE).unwrap();
        assert_eq!(column.data_type(), &timestamp);
        assert_eq!(column.to_data().buffer::<i64>(0)[0], want, "{unit:?}");
    }
}
