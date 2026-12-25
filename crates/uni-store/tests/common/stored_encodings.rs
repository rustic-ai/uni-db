// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Encodings that are on disk, pinned by value: the content UID of a vertex
//! and an edge, and the `__key_*` columns of a keyed index.
//!
//! Both have rules of their own, apart from `uni_common::semantics`. A UID is
//! stored with its row and in the UID index, and fork diff and promote pair
//! rows by it; a key column holds the key of every row written so far. A change
//! to either makes stored data disagree with new data, silently. If this test
//! fails, the change needs a migration, not new expectations.
//!
//! The expected values were computed at commit 6a041ac66, except the UIDs of
//! `null`. Until then a UID covered a null and the columns the engine fills.
//! No query result shows either, so the UID promote computed never matched the
//! registered one and each promote inserted the row again; now a UID leaves
//! both out. Vertices stored before keep the UID they have, pinned here as the
//! legacy form. No table is rewritten: a store that may hold them says so in
//! its manifest (`content_uids_without_nulls` is missing), and promote then
//! looks for what the index lacks by content (`fork::legacy_uid_rows`). An
//! edge's UID is never stored, so its change needs nothing.

// Rust guideline compliant

use std::collections::HashMap;

use uni_common::core::schema::{DataType, KeyKind};
use uni_common::{Properties, TemporalValue, UniId, Value};
use uni_store::storage::index_keys::{KeyValue, constant_key, derive};
use uni_store::storage::main_edge::MainEdgeDataset;
use uni_store::storage::vertex::VertexDataset;

fn map(entries: &[(&str, Value)]) -> Value {
    Value::Map(
        entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect(),
    )
}

fn datetime(nanos: i64, offset: i32, zone: Option<&str>) -> Value {
    Value::Temporal(TemporalValue::DateTime {
        nanos_since_epoch: nanos,
        offset_seconds: offset,
        timezone_name: zone.map(str::to_string),
    })
}

fn time(nanos: i64, offset: i32) -> Value {
    Value::Temporal(TemporalValue::Time {
        nanos_since_midnight: nanos,
        offset_seconds: offset,
    })
}

const HOUR: i64 = 3_600_000_000_000;
/// 2020-01-01T10:00:00Z.
const INSTANT: i64 = 1_577_872_800_000_000_000;

/// Values of every storable kind, with pairs that equal each other and differ
/// in their UID (`1` and `1.0`, one instant in two zones).
fn values() -> Vec<(&'static str, Value)> {
    vec![
        ("null", Value::Null),
        ("true", Value::Bool(true)),
        ("1", Value::Int(1)),
        ("1.0", Value::Float(1.0)),
        ("2^53+1", Value::Int(9_007_199_254_740_993)),
        ("0.0", Value::Float(0.0)),
        ("-0.0", Value::Float(-0.0)),
        ("NaN", Value::Float(f64::NAN)),
        ("text", Value::String("a\0\u{e9}".into())),
        ("bytes", Value::Bytes(vec![0, 1, 255])),
        (
            "list",
            Value::List(vec![Value::Int(1), Value::Null, Value::Float(2.0)]),
        ),
        (
            "map",
            map(&[("b", Value::Int(1)), ("a", Value::List(vec![]))]),
        ),
        (
            "date",
            Value::Temporal(TemporalValue::Date {
                days_since_epoch: 18_262,
            }),
        ),
        (
            "localtime",
            Value::Temporal(TemporalValue::LocalTime {
                nanos_since_midnight: 10 * HOUR,
            }),
        ),
        ("time Z", time(10 * HOUR, 0)),
        ("time +01:00", time(11 * HOUR, 3600)),
        (
            "localdatetime",
            Value::Temporal(TemporalValue::LocalDateTime {
                nanos_since_epoch: INSTANT,
            }),
        ),
        ("datetime Z", datetime(INSTANT, 0, None)),
        ("datetime +01:00", datetime(INSTANT, 3600, None)),
        (
            "datetime zone",
            datetime(INSTANT, 3600, Some("Europe/Berlin")),
        ),
        (
            "duration",
            Value::Temporal(TemporalValue::Duration {
                months: 1,
                days: 2,
                nanos: HOUR,
            }),
        ),
        (
            "btic",
            Value::Temporal(TemporalValue::Btic {
                lo: 473_385_600_000,
                hi: 504_921_600_000,
                meta: 0,
            }),
        ),
        (
            "point",
            map(&[
                ("type", Value::String("Point".into())),
                ("crs", Value::String("cartesian".into())),
                ("x", Value::Float(1.0)),
                ("y", Value::Float(-0.0)),
                ("z", Value::Null),
            ]),
        ),
        ("vector", Value::Vector(vec![1.0, 0.0])),
        (
            "sparse",
            Value::SparseVector {
                indices: vec![1, 7],
                values: vec![0.5, 2.0],
            },
        ),
        ("bits", Value::BinaryVector(vec![1, 2])),
    ]
}

/// First 16 bytes, as hexadecimal digits.
fn hex(uid: &UniId) -> String {
    uid.as_bytes()[..16]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

#[test]
fn content_uids_are_pinned() {
    const EXPECTED: &[(&str, &str, &str)] = &[
        (
            "null",
            "2df5ee4c45b26935478521c8ad4fae4f",
            "7a1d67e30ca8793341e3927e87c2aa56",
        ),
        (
            "true",
            "f7a24c49f9dee7d52093cf5aeb3c8e6a",
            "609f09e91fcb0dcc65ea81ec5a482b12",
        ),
        (
            "1",
            "f7476468282cd1b8996967e52fd35f6b",
            "786a7fe217029f7e31808df2968ab9db",
        ),
        (
            "1.0",
            "40f727d00e26ad73ddbb825b1dde7a8f",
            "fc16c012c1cc41fa046945a86c9653c4",
        ),
        (
            "2^53+1",
            "aabf766af4d9cd126f57e51da418eb5a",
            "644bddd60e4804dd692bb62a1433f43a",
        ),
        (
            "0.0",
            "a880351a6b64b633c2694feaef631242",
            "532f92f28c136334447343148465fc51",
        ),
        (
            "-0.0",
            "3e7bd4e49748eb36b12f7c94b69dddf4",
            "ad4387b5fdd74bc577b97bfdb951ff7f",
        ),
        (
            "NaN",
            "6ecda7ca2f7655252232db3d96aec907",
            "f9b0692be40242ee7b4a85ab2a25489f",
        ),
        (
            "text",
            "49ad743836b8a14b7cd7f47ffe0adf1e",
            "7c4d9321fc579c725ad6b14c3203c063",
        ),
        (
            "bytes",
            "aff7596bc3fbf5a830ecede6f90fa41a",
            "97d29bd43070785a721bd4f9e8966b61",
        ),
        (
            "list",
            "de2a53201316ca1fdbdb28171b9ba469",
            "40e675703d15c729e56821e623b996b0",
        ),
        (
            "map",
            "f7e6afe3c6765591be2ddf470c21650e",
            "a672b1e33d8aaa43937765ea0ac07b82",
        ),
        (
            "date",
            "835729f2ef0fc95f73efc53d293e04ec",
            "324243334cb37a4e18ec57be02beebde",
        ),
        (
            "localtime",
            "7881a48296242310e33cf0462c9b1da3",
            "ae4b25fa244183591cef73fceb4676ab",
        ),
        (
            "time Z",
            "4ea9c26f7c5e048dee98dbf46eef70cf",
            "3ae0687145d3d437ce746a1de33675a8",
        ),
        (
            "time +01:00",
            "dc49f8d0c8ba57519aaaf368aa728114",
            "614dad8a0c6363cfc3667cefa5f97365",
        ),
        (
            "localdatetime",
            "05c80c120451ca3c492dbd20f7d5d43f",
            "0e1cdf4434f56a1c8d6b5a701f1d4866",
        ),
        (
            "datetime Z",
            "3b9be922e028daa6c29560ba9760a4c6",
            "83c90f630dfc202bda2f0a4f6cd3b155",
        ),
        (
            "datetime +01:00",
            "a88494412ac2f6964cf0b43b93be67fb",
            "11f60f0c5aaf79dec0b249b3c3e99c45",
        ),
        (
            "datetime zone",
            "cc74a4ef7a85dfd1de6080b5db4cb78c",
            "ab65eaf61d59fe3d7e55d0cccd043e19",
        ),
        (
            "duration",
            "0da23478ac0b62f2674ce282b42d403f",
            "85a9b4f8bc7ff0099be29c24ea2ded74",
        ),
        (
            "btic",
            "f8777f6f94053d0b71136f1b2a24a453",
            "e9cbddca8a3b42e3bc22ee4899b8cf06",
        ),
        (
            "point",
            "8e042f1aab15bfb0e606556cce3604f3",
            "9e5e0677f35023db0d5bbb126ec1318a",
        ),
        (
            "vector",
            "8665a134077eddc1932339b6e5853c4c",
            "959d3428eb71ddba08228796ff4a1c71",
        ),
        (
            "sparse",
            "51bec2a22ef73d6f03a04544209abcc7",
            "1fa7dc61499f93f3e73c8a73899c1d67",
        ),
        (
            "bits",
            "f70c1fcd1148eff169f64f07de78288a",
            "e9b012dc5b01a808036d5f25848a63a6",
        ),
    ];
    let end = |id: &str| VertexDataset::compute_vertex_uid("N", Some(id), &Properties::new());
    let (src, dst) = (end("src"), end("dst"));
    let found: Vec<(&str, String, String)> = values()
        .into_iter()
        .map(|(name, value)| {
            let props = HashMap::from([("v".to_string(), value), ("w".into(), Value::Int(7))]);
            (
                name,
                hex(&VertexDataset::compute_vertex_uid("L", Some("e1"), &props)),
                hex(&MainEdgeDataset::compute_edge_uid(&src, &dst, "R", &props)),
            )
        })
        .collect();
    let expected: Vec<_> = EXPECTED
        .iter()
        .map(|(n, v, e)| (*n, (*v).to_string(), (*e).to_string()))
        .collect();
    assert_eq!(found, expected, "(value, vertex UID, edge UID)\n{found:#?}");
}

/// The UIDs rows of 6.x hold: a null and the engine's columns are hashed, a
/// key column is not, and everything else hashes as it does now.
#[test]
fn legacy_vertex_uids_are_pinned() {
    let legacy = |props: &Properties| VertexDataset::legacy_vertex_uid("L", Some("e1"), props);
    let current = |props: &Properties| VertexDataset::compute_vertex_uid("L", Some("e1"), props);
    let with = |name: &str, value: Value| {
        HashMap::from([(name.to_string(), value), ("w".into(), Value::Int(7))])
    };
    let bare = HashMap::from([("w".to_string(), Value::Int(7))]);

    let null = with("v", Value::Null);
    assert_eq!(hex(&legacy(&null)), "03416bfaeada17c88d977dffc1e3bb80");
    assert_eq!(current(&null), current(&bare));

    let generated = with("_gen_v", Value::Int(1));
    assert_ne!(legacy(&generated), legacy(&bare));
    assert_eq!(current(&generated), current(&bare));

    let key = with("__key_v", Value::Int(1));
    assert_eq!(legacy(&key), current(&bare));

    for (name, value) in values().into_iter().filter(|(_, v)| !v.is_null()) {
        let props = with("v", value);
        assert_eq!(legacy(&props), current(&props), "{name}");
    }
}

#[test]
fn stored_key_columns_are_pinned() {
    use KeyValue::{Float, Int, Str};
    let path = |value| KeyKind::MapPath {
        path: vec!["k".into()],
        value,
    };
    let point = |crs: &str, x: f64| {
        map(&[
            ("type", Value::String("Point".into())),
            ("crs", Value::String(crs.into())),
            ("x", Value::Float(x)),
            ("y", Value::Float(2.0)),
        ])
    };
    let in_map = |v: Value| map(&[("k", v)]);
    let plane = KeyKind::PointCoords {
        geographic: false,
        three_d: false,
    };
    let crs = plane.point_crs().expect("a point kind has a CRS");
    let cases: Vec<(&str, KeyKind, Value, Vec<Option<KeyValue>>)> = vec![
        (
            "datetime",
            KeyKind::DateTimeInstant,
            datetime(INSTANT, 3600, Some("Europe/Berlin")),
            vec![Some(Int(INSTANT))],
        ),
        (
            "time",
            KeyKind::TimeUtc,
            time(11 * HOUR, 3600),
            vec![Some(Int(10 * HOUR))],
        ),
        // No modulo: the instant before midnight stays negative.
        (
            "time before midnight",
            KeyKind::TimeUtc,
            time(0, 3600),
            vec![Some(Int(-HOUR))],
        ),
        (
            "btic",
            KeyKind::BticBounds,
            Value::String("1985".into()),
            vec![Some(Int(473_385_600_000)), Some(Int(504_921_600_000))],
        ),
        (
            "map string",
            path(DataType::String),
            in_map(Value::String("a".into())),
            vec![Some(Str("a".into()))],
        ),
        (
            "map integer",
            path(DataType::Int64),
            in_map(Value::Int(9_007_199_254_740_993)),
            vec![Some(Int(9_007_199_254_740_993))],
        ),
        (
            "map integer as float",
            path(DataType::Float64),
            in_map(Value::Int(1)),
            vec![Some(Float(1.0))],
        ),
        (
            "map f32",
            path(DataType::Float32),
            in_map(Value::Float(0.1)),
            vec![Some(Float(0.100_000_001_490_116_12))],
        ),
        ("map null", path(DataType::Int64), map(&[]), vec![None]),
        (
            "point",
            plane.clone(),
            point(crs, 1.0),
            vec![Some(Float(1.0)), Some(Float(2.0))],
        ),
        (
            "NaN point",
            plane.clone(),
            point(crs, f64::NAN),
            vec![None, None],
        ),
    ];
    for (name, kind, value, expected) in &cases {
        assert_eq!(&derive(kind, Some(value)), expected, "{name}");
    }
    // `==` on floats does not see the sign of a zero.
    for (kind, value) in [
        (path(DataType::Float64), in_map(Value::Float(-0.0))),
        (plane, point(crs, -0.0)),
    ] {
        let Some(Some(Float(key))) = derive(&kind, Some(&value)).into_iter().next() else {
            panic!("{kind:?} has no key for a zero");
        };
        assert!(key.is_sign_positive(), "{kind:?}");
    }
    assert_eq!(
        constant_key(&KeyKind::TimeUtc, &time(11 * HOUR, 3600)),
        Some(vec![Int(10 * HOUR)])
    );
}
