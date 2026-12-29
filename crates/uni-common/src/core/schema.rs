// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::core::edge_type::{
    MAX_SCHEMA_TYPE_ID, VIRTUAL_EDGE_TYPE_ID_SENTINEL, VIRTUAL_EDGE_TYPE_ID_START,
    is_schemaless_edge_type, make_schemaless_id,
};
use crate::core::name_claims::{FreeNames, NameClaims, refuse_claimed};
use crate::core::names::{self, NameKind};
use crate::sync::{acquire_read, acquire_write};
use anyhow::{Result, anyhow};
use chrono::{DateTime, Utc};
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectStorePath;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, RwLock, Weak};

mod index_types;
pub use index_types::*;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
pub enum SchemaElementState {
    Active,
    Hidden {
        since: DateTime<Utc>,
        last_active_snapshot: String, // SnapshotId
    },
    Tombstone {
        since: DateTime<Utc>,
    },
}

impl SchemaElementState {
    /// Whether the element was dropped, and only its record is left.
    fn is_dropped(&self) -> bool {
        matches!(self, Self::Tombstone { .. })
    }
}

use arrow_schema::{DataType as ArrowDataType, Field, Fields, TimeUnit};

/// Returns the canonical struct field definitions for DateTime encoding in Arrow.
///
/// DateTime is encoded as a 3-field struct to preserve timezone information:
/// - `nanos_since_epoch`: i64 nanoseconds since Unix epoch (UTC)
/// - `offset_seconds`: i32 seconds offset from UTC (e.g., +3600 for +01:00)
/// - `timezone_name`: Optional IANA timezone name (e.g., "America/New_York")
pub fn datetime_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new(
            "nanos_since_epoch",
            ArrowDataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        ),
        Field::new("offset_seconds", ArrowDataType::Int32, true),
        Field::new("timezone_name", ArrowDataType::Utf8, true),
    ])
}

/// Returns the canonical struct field definitions for Time encoding in Arrow.
///
/// Time is encoded as a 2-field struct to preserve timezone offset:
/// - `nanos_since_midnight`: i64 nanoseconds since midnight (0-86,399,999,999,999)
/// - `offset_seconds`: i32 seconds offset from UTC (e.g., +3600 for +01:00)
pub fn time_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new(
            "nanos_since_midnight",
            ArrowDataType::Time64(TimeUnit::Nanosecond),
            true,
        ),
        Field::new("offset_seconds", ArrowDataType::Int32, true),
    ])
}

/// Detects if an Arrow DataType is the canonical DateTime struct.
pub fn is_datetime_struct(arrow_dt: &ArrowDataType) -> bool {
    matches!(arrow_dt, ArrowDataType::Struct(fields) if *fields == datetime_struct_fields())
}

/// Detects if an Arrow DataType is the canonical Time struct.
pub fn is_time_struct(arrow_dt: &ArrowDataType) -> bool {
    matches!(arrow_dt, ArrowDataType::Struct(fields) if *fields == time_struct_fields())
}

/// The canonical Arrow struct fields for a `DataType::SparseVector` column:
/// `Struct { indices: List<UInt32>, values: List<Float32> }`. Two parallel
/// variable-length lists in one struct. Both lists are non-null — an empty
/// sparse vector stores as two empty lists, never null. The write and read
/// sides both route through this one definition so they cannot drift (the same
/// lockstep discipline as the temporal structs above).
pub fn sparse_vector_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new(
            "indices",
            ArrowDataType::List(Arc::new(Field::new("item", ArrowDataType::UInt32, true))),
            false,
        ),
        Field::new(
            "values",
            ArrowDataType::List(Arc::new(Field::new("item", ArrowDataType::Float32, true))),
            false,
        ),
    ])
}

/// Detects if an Arrow DataType is the canonical SparseVector struct.
pub fn is_sparse_vector_struct(arrow_dt: &ArrowDataType) -> bool {
    matches!(arrow_dt, ArrowDataType::Struct(fields) if *fields == sparse_vector_struct_fields())
}

/// Field metadata marking an Arrow `LargeBinary` field as a raw `DataType::Bytes`
/// value rather than a tagged CypherValue/Duration blob.
///
/// Stamped on the child field of `List(Bytes)` / `Map(_, Bytes)` container types so
/// the read path decodes each element verbatim instead of through the tagged codec
/// (which would read `byte[0]` as a type tag). CV-encoded containers carry no such
/// marker and keep the codec path. See the read-side honoring in `arrow_convert`.
pub fn raw_bytes_field_metadata() -> HashMap<String, String> {
    HashMap::from([("uni_raw_bytes".to_string(), "true".to_string())])
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
pub enum CrdtType {
    GCounter,
    GSet,
    ORSet,
    LWWRegister,
    LWWMap,
    Rga,
    VectorClock,
    VCRegister,
}

impl CrdtType {
    /// Returns the canonical variant name for this CRDT type.
    ///
    /// The returned strings must stay in sync with `uni_crdt::Crdt::type_name`,
    /// so a written CRDT value can be validated against its schema-declared
    /// variant (see uni-store's write-time CRDT enforcement).
    ///
    /// # Examples
    /// ```
    /// use uni_common::core::schema::CrdtType;
    /// assert_eq!(CrdtType::GCounter.type_name(), "GCounter");
    /// ```
    #[must_use]
    pub fn type_name(&self) -> &'static str {
        match self {
            CrdtType::GCounter => "GCounter",
            CrdtType::GSet => "GSet",
            CrdtType::ORSet => "ORSet",
            CrdtType::LWWRegister => "LWWRegister",
            CrdtType::LWWMap => "LWWMap",
            CrdtType::Rga => "Rga",
            CrdtType::VectorClock => "VectorClock",
            CrdtType::VCRegister => "VCRegister",
        }
    }

    /// The SCREAMING_SNAKE name used by the Python `CrdtType.__repr__`.
    ///
    /// Distinct from [`CrdtType::type_name`], which renders `GCounter` where
    /// this renders `G_COUNTER`. Both are Python-visible through different
    /// surfaces, so neither can adopt the other's spelling; what they can share
    /// is living beside the enum, where `#[non_exhaustive]` does not force a
    /// catch-all and a new variant is a compile error rather than an
    /// `"UNKNOWN"`.
    #[must_use]
    pub fn repr_name(&self) -> &'static str {
        match self {
            CrdtType::GCounter => "G_COUNTER",
            CrdtType::GSet => "G_SET",
            CrdtType::ORSet => "OR_SET",
            CrdtType::LWWRegister => "LWW_REGISTER",
            CrdtType::LWWMap => "LWW_MAP",
            CrdtType::Rga => "RGA",
            CrdtType::VectorClock => "VECTOR_CLOCK",
            CrdtType::VCRegister => "VC_REGISTER",
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum PointType {
    Geographic,  // WGS84
    Cartesian2D, // x, y
    Cartesian3D, // x, y, z
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
pub enum DataType {
    String,
    Int32,
    Int64,
    Float32,
    Float64,
    Bool,
    Timestamp,
    Date,
    Time,
    DateTime,
    Duration,
    CypherValue,
    Bytes,
    Point(PointType),
    Vector {
        dimensions: usize,
    },
    /// Learned-sparse vector (SPLADE / BGE-M3). `dimensions` is the term-space
    /// cardinality (max term id + 1) used for validation and index config.
    SparseVector {
        dimensions: usize,
    },
    /// Binary/bit vector for Hamming/Jaccard similarity. `dimensions` is the
    /// number of `u8` lanes (each lane holds 8 bits), stored as
    /// `FixedSizeList<UInt8>`. Exact/brute-force only — Lance ANN over binary
    /// metrics is not wired, so a `BinaryVector` column builds no ANN index.
    BinaryVector {
        dimensions: usize,
    },
    Btic,
    Crdt(CrdtType),
    List(Box<DataType>),
    Map(Box<DataType>, Box<DataType>),
}

impl DataType {
    /// The canonical type spec: the spelling accepted by the Python bindings'
    /// `parse_data_type`, and what `PropertyMetadata.data_type` reports.
    ///
    /// Lowercase and colon-separated (`"string"`, `"vector:128"`,
    /// `"list:string"`, `"map:string:float64"`), deliberately *not*
    /// [`Self::repr_name`]'s `"STRING"` / `"vector(8)"`, which is for
    /// `__repr__` and does not parse. The point of this spelling is that a type
    /// read off a schema can be fed straight back into `.property(name, spec)`.
    ///
    /// Beside the enum, and exhaustive with no catch-all, for the reason on
    /// [`Self::repr_name`]: `DataType` is `#[non_exhaustive]`, so a mapping
    /// written downstream is forced to carry a catch-all and cannot be
    /// compiler-checked. That is how `PropertyMetadata.data_type` came to report
    /// a `format!("{:?}")` rendering — `"BinaryVector { dimensions: 64 }"` —
    /// to Python as a type name.
    ///
    /// One known asymmetry: `Timestamp` renders `"timestamp"`, which the parser
    /// maps to `DateTime`, because it has always accepted `"timestamp"` as a
    /// spelling of `DateTime`. Re-pointing it would silently change the column
    /// type of existing callers, which is worse than the asymmetry. The
    /// round-trip test documents it.
    #[must_use]
    pub fn type_spec(&self) -> String {
        match self {
            DataType::String => "string".to_string(),
            DataType::Int32 => "int32".to_string(),
            DataType::Int64 => "int64".to_string(),
            DataType::Float32 => "float32".to_string(),
            DataType::Float64 => "float64".to_string(),
            DataType::Bool => "bool".to_string(),
            DataType::Timestamp => "timestamp".to_string(),
            DataType::Date => "date".to_string(),
            DataType::Time => "time".to_string(),
            DataType::DateTime => "datetime".to_string(),
            DataType::Duration => "duration".to_string(),
            DataType::CypherValue => "json".to_string(),
            DataType::Bytes => "bytes".to_string(),
            DataType::Btic => "btic".to_string(),
            DataType::Point(p) => match p {
                PointType::Geographic => "point:geographic".to_string(),
                PointType::Cartesian2D => "point:cartesian2d".to_string(),
                PointType::Cartesian3D => "point:cartesian3d".to_string(),
            },
            DataType::Vector { dimensions } => format!("vector:{dimensions}"),
            DataType::SparseVector { dimensions } => format!("sparse_vector:{dimensions}"),
            DataType::BinaryVector { dimensions } => format!("binary_vector:{dimensions}"),
            DataType::Crdt(ct) => format!("crdt:{}", ct.type_name()),
            DataType::List(inner) => format!("list:{}", inner.type_spec()),
            DataType::Map(k, v) => format!("map:{}:{}", k.type_spec(), v.type_spec()),
        }
    }

    /// The name used by the Python `DataType.__repr__`, without the
    /// `DataType.` prefix.
    ///
    /// Beside the enum rather than in the binding, because `DataType` is
    /// `#[non_exhaustive]`: a match downstream is forced to carry a catch-all
    /// and so cannot be compiler-checked, which is how `BinaryVector` came to
    /// be absent from the binding's copy and fall to its `_ => "UNKNOWN"` arm.
    /// No caller could observe that, since `PyDataType` is only built from
    /// Python's own constructors — which have no `binary_vector` — and is never
    /// produced from a Rust `DataType`; the omission was latent, not live.
    /// Here the match is exhaustive and a new variant fails to build.
    ///
    /// The mixed casing is inherited and deliberate — scalars are
    /// SCREAMING_SNAKE, parameterised kinds are lowercase with their argument —
    /// and the strings are API, so they are preserved exactly rather than
    /// tidied.
    #[must_use]
    pub fn repr_name(&self) -> String {
        match self {
            DataType::String => "STRING".to_string(),
            DataType::Int32 => "INT32".to_string(),
            DataType::Int64 => "INT64".to_string(),
            DataType::Float32 => "FLOAT32".to_string(),
            DataType::Float64 => "FLOAT64".to_string(),
            DataType::Bool => "BOOL".to_string(),
            DataType::Timestamp => "TIMESTAMP".to_string(),
            DataType::Date => "DATE".to_string(),
            DataType::Time => "TIME".to_string(),
            DataType::DateTime => "DATETIME".to_string(),
            DataType::Duration => "DURATION".to_string(),
            DataType::CypherValue => "JSON".to_string(),
            DataType::Bytes => "BYTES".to_string(),
            DataType::Point(_) => "POINT".to_string(),
            DataType::Btic => "BTIC".to_string(),
            DataType::Vector { dimensions } => format!("vector({dimensions})"),
            DataType::SparseVector { dimensions } => format!("sparse_vector({dimensions})"),
            DataType::BinaryVector { dimensions } => format!("binary_vector({dimensions})"),
            DataType::Crdt(ct) => format!("crdt(CrdtType.{})", ct.repr_name()),
            DataType::List(inner) => format!("list(DataType.{})", inner.repr_name()),
            DataType::Map(k, v) => format!(
                "map(DataType.{}, DataType.{})",
                k.repr_name(),
                v.repr_name()
            ),
        }
    }

    // Alias for compatibility/convenience if needed, but preferable to use exact types.
    #[allow(non_upper_case_globals)]
    pub const Float: DataType = DataType::Float64;
    #[allow(non_upper_case_globals)]
    pub const Int: DataType = DataType::Int64;

    pub fn to_arrow(&self) -> ArrowDataType {
        match self {
            DataType::String => ArrowDataType::Utf8,
            DataType::Int32 => ArrowDataType::Int32,
            DataType::Int64 => ArrowDataType::Int64,
            DataType::Float32 => ArrowDataType::Float32,
            DataType::Float64 => ArrowDataType::Float64,
            DataType::Bool => ArrowDataType::Boolean,
            DataType::Timestamp => {
                ArrowDataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
            }
            DataType::Date => ArrowDataType::Date32,
            DataType::Time => ArrowDataType::Struct(time_struct_fields()),
            DataType::DateTime => ArrowDataType::Struct(datetime_struct_fields()),
            DataType::Duration => ArrowDataType::LargeBinary, // Lance doesn't support Interval(MonthDayNano); use CypherValue codec
            DataType::CypherValue => ArrowDataType::LargeBinary, // MessagePack-tagged binary encoding
            DataType::Bytes => ArrowDataType::LargeBinary, // raw byte buffer (no codec wrapping)
            DataType::Point(pt) => match pt {
                PointType::Geographic => ArrowDataType::Struct(Fields::from(vec![
                    Field::new("latitude", ArrowDataType::Float64, false),
                    Field::new("longitude", ArrowDataType::Float64, false),
                    Field::new("crs", ArrowDataType::Utf8, false),
                ])),
                PointType::Cartesian2D => ArrowDataType::Struct(Fields::from(vec![
                    Field::new("x", ArrowDataType::Float64, false),
                    Field::new("y", ArrowDataType::Float64, false),
                    Field::new("crs", ArrowDataType::Utf8, false),
                ])),
                PointType::Cartesian3D => ArrowDataType::Struct(Fields::from(vec![
                    Field::new("x", ArrowDataType::Float64, false),
                    Field::new("y", ArrowDataType::Float64, false),
                    Field::new("z", ArrowDataType::Float64, false),
                    Field::new("crs", ArrowDataType::Utf8, false),
                ])),
            },
            DataType::Vector { dimensions } => ArrowDataType::FixedSizeList(
                Arc::new(Field::new("item", ArrowDataType::Float32, true)),
                *dimensions as i32,
            ),
            DataType::SparseVector { .. } => ArrowDataType::Struct(sparse_vector_struct_fields()),
            DataType::BinaryVector { dimensions } => ArrowDataType::FixedSizeList(
                Arc::new(Field::new("item", ArrowDataType::UInt8, true)),
                *dimensions as i32,
            ),
            DataType::Btic => ArrowDataType::FixedSizeBinary(24),
            DataType::Crdt(_) => ArrowDataType::Binary, // Store CRDT as binary MessagePack
            DataType::List(inner) => {
                // A raw `Bytes` element maps to Arrow `LargeBinary`, indistinguishable
                // from a CV-encoded element by type alone; mark the child field so the
                // read path decodes it verbatim rather than through the tagged codec.
                let item = Field::new("item", inner.to_arrow(), true);
                let item = if matches!(**inner, DataType::Bytes) {
                    item.with_metadata(raw_bytes_field_metadata())
                } else {
                    item
                };
                ArrowDataType::List(Arc::new(item))
            }
            DataType::Map(key, value) => {
                // The value child's Arrow storage MUST agree with `build_map_column` in
                // uni-store: typed scalars use their own Arrow type; `Bytes` is a
                // raw-bytes-marked `LargeBinary`; every other (nested/non-scalar) value type
                // is CypherValue-encoded into an UNMARKED `LargeBinary` (decoded back through
                // the tagged codec on read). Gated by `map_value_is_typed` so the two sites
                // can't drift.
                let value_field = if value.map_value_is_typed() {
                    let f = Field::new("value", value.to_arrow(), true);
                    if matches!(**value, DataType::Bytes) {
                        f.with_metadata(raw_bytes_field_metadata())
                    } else {
                        f
                    }
                } else {
                    Field::new("value", ArrowDataType::LargeBinary, true)
                };
                ArrowDataType::List(Arc::new(Field::new(
                    "item",
                    ArrowDataType::Struct(Fields::from(vec![
                        Field::new("key", key.to_arrow(), false),
                        value_field,
                    ])),
                    true,
                )))
            }
        }
    }

    /// Whether a `Map(_, self)` VALUE is stored as a typed Arrow child (this set) versus a
    /// CypherValue-encoded `LargeBinary` fallback child (everything else, e.g. `Vector`,
    /// `List`, `Map`, temporal). This MUST stay in lockstep with the explicit value-type
    /// arms of `build_map_column` in uni-store (the `_` arm there is the CV fallback).
    pub fn map_value_is_typed(&self) -> bool {
        matches!(
            self,
            DataType::String
                | DataType::Int64
                | DataType::Int32
                | DataType::Float64
                | DataType::Float32
                | DataType::Bool
                | DataType::Bytes
        )
    }

    /// Whether a column of this type holds `value`, itself or in the form
    /// [`Self::declared_form`] gives it.
    ///
    /// Exact but for vector dimensions, which [`Self::check_vector_dims`]
    /// checks: what this admits [`encode_column`] stores, and what it refuses
    /// would be lost there. `Value::Null` is always accepted, since whether a
    /// column admits nulls is a separate question; so is every value of a
    /// `CypherValue` or `Crdt` column, of which the latter has its own check.
    ///
    /// The widenings are an `Int` into a float, a number of nanoseconds since
    /// 1970 into a `Timestamp`, text into a `Timestamp` or `Btic`, and a list
    /// of numbers into a vector. A number outside the range of the type is
    /// refused, and so is any number for the other temporal types: `2020` for a
    /// `Date` is meant as a year, and was stored as a number of days
    /// ([`Self::recorded_form`]). Text for them is refused as well: the write
    /// path parses it first.
    ///
    /// # Examples
    /// ```
    /// use uni_common::core::schema::DataType;
    /// use uni_common::Value;
    ///
    /// assert!(DataType::Float64.accepts(&Value::Int(3))); // Int widens to Float
    /// assert!(DataType::Bool.accepts(&Value::Null)); // Null always accepted
    /// assert!(!DataType::Int32.accepts(&Value::Int(3_000_000_000))); // out of range
    /// assert!(!DataType::DateTime.accepts(&Value::String("2026-01-01T00:00:00Z".into())));
    /// ```
    ///
    /// [`encode_column`]: crate::arrow_value::encode_column
    pub fn accepts(&self, value: &crate::value::Value) -> bool {
        use crate::value::{TemporalValue, Value};

        // Null is universally accepted; nullability is a separate concern.
        if matches!(value, Value::Null) {
            return true;
        }

        match self {
            // Opaque / dynamically-typed columns accept any value.
            DataType::CypherValue | DataType::Crdt(_) => true,
            DataType::Point(kind) => crate::arrow_value::point_parts(value, *kind).is_some(),

            DataType::String => matches!(value, Value::String(_)),
            DataType::Int32 => matches!(value, Value::Int(i) if i32::try_from(*i).is_ok()),
            DataType::Int64 => matches!(value, Value::Int(_)),
            // Int widens to Float losslessly for the ranges we care about.
            DataType::Float32 => value
                .as_f64()
                .and_then(crate::arrow_value::narrowed)
                .is_some(),
            DataType::Float64 => matches!(value, Value::Int(_) | Value::Float(_)),
            DataType::Bool => matches!(value, Value::Bool(_)),

            // Non-struct timestamp column: storage parses strings and takes an
            // int as nanoseconds since 1970, its own storage form, on purpose.
            // Both are lossless (unlike the DateTime struct column below).
            DataType::Timestamp => crate::arrow_value::instant_nanos(value).is_some(),
            DataType::DateTime => matches!(
                value,
                Value::Temporal(
                    TemporalValue::DateTime { .. } | TemporalValue::LocalDateTime { .. }
                )
            ),
            DataType::Date => matches!(value, Value::Temporal(TemporalValue::Date { .. })),
            DataType::Time => matches!(
                value,
                Value::Temporal(TemporalValue::Time { .. } | TemporalValue::LocalTime { .. })
            ),
            DataType::Duration => {
                matches!(value, Value::Temporal(TemporalValue::Duration { .. }))
            }
            DataType::Bytes => matches!(value, Value::Bytes(_)),
            DataType::Btic => match value {
                Value::Temporal(TemporalValue::Btic { .. }) => true,
                Value::String(text) => uni_btic::parse::parse_btic_literal(text).is_ok(),
                _ => false,
            },
            // Shape-only: declared dimensions are enforced by `check_vector_dims`,
            // which the write paths call alongside this predicate (issue #137).
            DataType::Vector { .. } => matches!(value, Value::Vector(_) | Value::List(_)),
            // `Value::Map` is the degraded form a `SparseVector` collapses into
            // when round-tripped through `#[serde(untagged)]` persistence (e.g.
            // the WAL's serde_json mutation log); accept it like `Vector` accepts
            // `List`. The column builder re-extracts `{indices, values}`.
            DataType::SparseVector { .. } => value.sparse_parts().is_some(),
            // Shape-only: the declared lane count is enforced by
            // `check_vector_dims`. A `Value::List` of byte-valued integers is the
            // literal input form, coerced to `BinaryVector` by the write path.
            DataType::BinaryVector { .. } => {
                matches!(value, Value::BinaryVector(_) | Value::List(_))
            }
            // Shape-only: for `List(Vector)` multi-vector columns, per-token
            // dimensions are enforced by `check_vector_dims` (issue #137).
            DataType::List(inner) => {
                matches!(value, Value::List(items) if items.iter().all(|v| inner.accepts(v)))
            }
            // Values of the other types are stored encoded, as any value.
            DataType::Map(key, inner) => {
                matches!(**key, DataType::String)
                    && matches!(
                        value,
                        Value::Map(entries)
                            if !inner.map_value_is_typed() || entries.values().all(|v| inner.accepts(v))
                    )
            }
        }
    }

    /// Checks a value's dimensions against a declared vector column type.
    ///
    /// The dimension-aware companion to [`DataType::accepts`] (which is shape-only):
    /// for `Vector { dimensions }` columns the value must be a `Value::Vector` or an
    /// all-numeric `Value::List` of exactly `dimensions` elements; for
    /// `List(Vector { dimensions })` multi-vector columns every token must satisfy the
    /// same rule (an empty token list is a legal empty multi-vector). `Value::Null` is
    /// always accepted — nullability is enforced separately — and every non-vector
    /// `DataType` returns `Ok(())`, so callers may invoke this unconditionally.
    ///
    /// Guards against the silent data loss of issue #137, where wrong-length vectors
    /// were accepted at write time and nulled at flush by the Arrow converters.
    ///
    /// # Errors
    /// Returns a [`VectorDimError`] describing the first offending value: a length
    /// mismatch, a non-numeric list element, a non-vector value in a vector column,
    /// or their per-token counterparts for multi-vector columns.
    pub fn check_vector_dims(&self, value: &crate::value::Value) -> Result<(), VectorDimError> {
        use crate::value::Value;

        if matches!(value, Value::Null) {
            return Ok(());
        }

        match self {
            DataType::Vector { dimensions } => check_dense_vector_value(value, *dimensions),
            DataType::BinaryVector { dimensions } => check_binary_vector_value(value, *dimensions),
            DataType::List(inner) => {
                let DataType::Vector { dimensions } = inner.as_ref() else {
                    return match value {
                        Value::List(items) => {
                            items.iter().try_for_each(|v| inner.check_vector_dims(v))
                        }
                        _ => Ok(()),
                    };
                };
                let Value::List(tokens) = value else {
                    return Err(VectorDimError::NotATokenList {
                        actual: value_variant_name(value),
                    });
                };
                for (token, token_value) in tokens.iter().enumerate() {
                    check_dense_vector_value(token_value, *dimensions)
                        .map_err(|e| e.for_token(token))?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Checks that every date and time `value` holds for this type is one a
    /// 64-bit nanosecond timestamp represents.
    ///
    /// The temporal constructors carry one outside that range as text. A
    /// `DATETIME` or `TIMESTAMP` column cannot hold it and stored NULL. Looks
    /// inside declared lists and maps; every other type returns `Ok(())`, so
    /// callers may invoke this unconditionally.
    ///
    /// # Errors
    /// [`DatetimeRangeError`] with the first offending text.
    pub fn check_datetime_range(
        &self,
        value: &crate::value::Value,
    ) -> Result<(), DatetimeRangeError> {
        use crate::value::Value;
        match (self, value) {
            (DataType::DateTime | DataType::Timestamp, Value::String(text))
                if crate::datetime::is_out_of_range(text) =>
            {
                Err(DatetimeRangeError {
                    value: text.clone(),
                })
            }
            (DataType::List(inner), Value::List(items)) => items
                .iter()
                .try_for_each(|item| inner.check_datetime_range(item)),
            (DataType::Map(_, inner), Value::Map(entries)) => entries
                .values()
                .try_for_each(|item| inner.check_datetime_range(item)),
            _ => Ok(()),
        }
    }

    /// Whether a column of this type stores `value` as it is, without loss:
    /// what [`Self::accepts`] admits, at the declared vector dimensions and
    /// within the range of a timestamp.
    #[must_use]
    pub fn stores_as_is(&self, value: &crate::value::Value) -> bool {
        self.accepts(value)
            && self.check_vector_dims(value).is_ok()
            && self.check_datetime_range(value).is_ok()
    }

    /// Rewrites `value` into the form a flushed row of a column of this type
    /// reads back as.
    ///
    /// [`DataType::accepts`] admits more spellings of a value than a column
    /// has: an `Int` into a float column, a number a `Float32` rounds, a list
    /// of numbers as a vector, a date and time
    /// whose offset a `Timestamp` has no place for, a point with a null `z`.
    /// Every write path stores the one form, so the content UID, which hashes
    /// a `Vector` and a `List` differently, and what a row reads as do not
    /// depend on the path that wrote it or on whether it has been flushed.
    ///
    /// Every other value is returned unchanged, including one this type does
    /// not accept: refusing it is the caller's type check.
    #[must_use]
    pub fn declared_form(&self, value: crate::value::Value) -> crate::value::Value {
        use crate::arrow_value::{instant_nanos, narrowed, point_keys, point_map, point_parts};
        use crate::value::{TemporalValue, Value};

        let form = match (self, &value) {
            (_, Value::Null) => None,
            (DataType::Float64, Value::Int(_)) => value.as_f64().map(Value::Float),
            (DataType::Float32, _) => value
                .as_f64()
                .and_then(narrowed)
                .map(|f| Value::Float(f.into())),
            (DataType::Timestamp, _) => instant_nanos(&value).map(|nanos_since_epoch| {
                Value::Temporal(TemporalValue::DateTime {
                    nanos_since_epoch,
                    offset_seconds: 0,
                    timezone_name: None,
                })
            }),
            (DataType::Btic, Value::String(text)) => {
                uni_btic::parse::parse_btic_literal(text).ok().map(|b| {
                    Value::Temporal(TemporalValue::Btic {
                        lo: b.lo(),
                        hi: b.hi(),
                        meta: b.meta(),
                    })
                })
            }
            (DataType::Point(kind), Value::Map(_)) => point_parts(&value, *kind)
                .map(|(coordinates, crs)| point_map(point_keys(*kind).0, &coordinates, crs)),
            (DataType::SparseVector { .. }, Value::Map(_)) => value
                .sparse_parts()
                .map(|(indices, values)| Value::SparseVector { indices, values }),
            (DataType::Vector { .. }, Value::List(items)) => items
                .iter()
                .map(|v| v.as_f64().and_then(narrowed))
                .collect::<Option<_>>()
                .map(Value::Vector),
            (DataType::BinaryVector { .. }, Value::List(items)) => items
                .iter()
                .map(|v| v.as_i64().and_then(|lane| u8::try_from(lane).ok()))
                .collect::<Option<_>>()
                .map(Value::BinaryVector),
            _ => None,
        };
        if let Some(form) = form {
            return form;
        }
        match (self, value) {
            (DataType::List(inner), Value::List(items)) => {
                Value::List(items.into_iter().map(|v| inner.declared_form(v)).collect())
            }
            (DataType::Map(_, inner), Value::Map(entries)) if inner.map_value_is_typed() => {
                Value::Map(
                    entries
                        .into_iter()
                        .map(|(k, v)| (k, inner.declared_form(v)))
                        .collect(),
                )
            }
            (_, value) => value,
        }
    }

    /// Reads a `value` that an earlier release took for a property of this type.
    ///
    /// Up to 7.0.1 a `Date`, also in a list, took a number as days since 1970.
    /// A write of one is refused now ([`DataType::accepts`]), but one that was
    /// committed must not be lost: what recovers recorded writes (the replay of
    /// a log, the move of a fork's rows into a label table) calls this first.
    /// Every other value is returned unchanged.
    ///
    /// # Examples
    /// ```
    /// use uni_common::core::schema::DataType;
    /// use uni_common::{TemporalValue, Value};
    ///
    /// let date = Value::Temporal(TemporalValue::Date { days_since_epoch: 1 });
    /// assert_eq!(DataType::Date.recorded_form(Value::Int(1)), date);
    /// assert!(!DataType::Date.accepts(&Value::Int(1)));
    /// ```
    #[must_use]
    pub fn recorded_form(&self, value: crate::value::Value) -> crate::value::Value {
        use crate::value::{TemporalValue, Value};
        match (self, value) {
            (DataType::Date, Value::Int(days)) => i32::try_from(days)
                .map_or(Value::Int(days), |days_since_epoch| {
                    Value::Temporal(TemporalValue::Date { days_since_epoch })
                }),
            (DataType::List(inner), Value::List(items)) => {
                Value::List(items.into_iter().map(|v| inner.recorded_form(v)).collect())
            }
            (_, value) => value,
        }
    }
}

/// A date and time no declared `DATETIME` or `TIMESTAMP` property can hold.
///
/// Produced by [`DataType::check_datetime_range`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatetimeRangeError {
    /// The value, as text.
    value: String,
}

impl DatetimeRangeError {
    /// The refusal of the value for `property`, declared as `declared`: the
    /// type error a write of any other value the type cannot hold gets.
    #[must_use]
    pub fn for_property(&self, property: &str, declared: &DataType) -> crate::api::error::UniError {
        crate::api::error::UniError::Type {
            expected: format!(
                "TypeError: property '{property}' is declared {declared:?} but {self}"
            ),
            actual: String::new(),
        }
    }
}

impl std::fmt::Display for DatetimeRangeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} is outside the supported range, {} to {}",
            self.value,
            crate::datetime::MIN_DATETIME,
            crate::datetime::MAX_DATETIME
        )
    }
}

impl std::error::Error for DatetimeRangeError {}

/// Why a value cannot be stored in a declared `VECTOR(dim)` or multi-vector column.
///
/// Produced by [`DataType::check_vector_dims`] and [`check_dense_vector_value`].
/// Messages carry the declared and actual lengths so write-path errors are
/// actionable; callers prefix the property name and declared type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VectorDimError {
    /// The vector has the wrong number of elements.
    WrongLength {
        /// Declared column dimensions.
        expected: usize,
        /// Actual element count of the offending value.
        actual: usize,
    },
    /// A list element is not `Int` or `Float`.
    NonNumericElement {
        /// Zero-based index of the offending element.
        index: usize,
    },
    /// The value is not a vector or list at all.
    NotAVector {
        /// Variant name of the offending value.
        actual: &'static str,
    },
    /// A multi-vector token has the wrong number of elements.
    TokenWrongLength {
        /// Zero-based token index within the multi-vector.
        token: usize,
        /// Declared per-token dimensions.
        expected: usize,
        /// Actual element count of the offending token.
        actual: usize,
    },
    /// A multi-vector token contains a non-numeric element.
    TokenNonNumericElement {
        /// Zero-based token index within the multi-vector.
        token: usize,
        /// Zero-based index of the offending element within the token.
        index: usize,
    },
    /// A multi-vector token is not a vector or list.
    TokenNotAVector {
        /// Zero-based token index within the multi-vector.
        token: usize,
        /// Variant name of the offending token.
        actual: &'static str,
    },
    /// The value for a multi-vector column is not a list of tokens.
    NotATokenList {
        /// Variant name of the offending value.
        actual: &'static str,
    },
}

impl VectorDimError {
    /// Maps a dense-kernel error to its per-token counterpart for multi-vector columns.
    fn for_token(self, token: usize) -> Self {
        match self {
            Self::WrongLength { expected, actual } => Self::TokenWrongLength {
                token,
                expected,
                actual,
            },
            Self::NonNumericElement { index } => Self::TokenNonNumericElement { token, index },
            Self::NotAVector { actual } => Self::TokenNotAVector { token, actual },
            other => other,
        }
    }
}

impl std::fmt::Display for VectorDimError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WrongLength { expected, actual } => write!(
                f,
                "got a vector of length {actual}, expected {expected} dimensions"
            ),
            Self::NonNumericElement { index } => {
                write!(f, "element {index} is not numeric")
            }
            Self::NotAVector { actual } => {
                write!(f, "got a non-vector value of type {actual}")
            }
            Self::TokenWrongLength {
                token,
                expected,
                actual,
            } => write!(
                f,
                "token {token} has {actual} dimensions, expected {expected}"
            ),
            Self::TokenNonNumericElement { token, index } => {
                write!(f, "token {token} element {index} is not numeric")
            }
            Self::TokenNotAVector { token, actual } => {
                write!(f, "token {token} is not a vector (got {actual})")
            }
            Self::NotATokenList { actual } => write!(
                f,
                "got a non-list value of type {actual} for a multi-vector column"
            ),
        }
    }
}

impl std::error::Error for VectorDimError {}

/// Checks one dense vector value against a declared dimension count.
///
/// The per-token kernel behind [`DataType::check_vector_dims`], exposed so the
/// storage-layer converters can validate individual multi-vector tokens with the
/// same semantics: `Value::Null` is accepted (a legal null row), a `Value::Vector`
/// must have exactly `dimensions` elements, and a `Value::List` must additionally
/// be all-numeric (`Int` or `Float`).
///
/// # Errors
/// Returns [`VectorDimError::WrongLength`] on a length mismatch (an empty list
/// reports `actual: 0`), [`VectorDimError::NonNumericElement`] for a `String`,
/// `Null`, or other non-numeric list element, and [`VectorDimError::NotAVector`]
/// for any other value variant.
pub fn check_dense_vector_value(
    value: &crate::value::Value,
    dimensions: usize,
) -> Result<(), VectorDimError> {
    use crate::value::Value;

    match value {
        Value::Null => Ok(()),
        Value::Vector(v) => {
            if v.len() == dimensions {
                Ok(())
            } else {
                Err(VectorDimError::WrongLength {
                    expected: dimensions,
                    actual: v.len(),
                })
            }
        }
        Value::List(items) => {
            if items.len() != dimensions {
                return Err(VectorDimError::WrongLength {
                    expected: dimensions,
                    actual: items.len(),
                });
            }
            if let Some(index) = items.iter().position(|e| !e.is_number()) {
                return Err(VectorDimError::NonNumericElement { index });
            }
            Ok(())
        }
        other => Err(VectorDimError::NotAVector {
            actual: value_variant_name(other),
        }),
    }
}

/// Validates a value against a declared `BinaryVector(dimensions)` column.
///
/// The binary-vector companion to [`check_dense_vector_value`]: `dimensions` is
/// the number of `u8` lanes. Accepts a [`Value::BinaryVector`](crate::value::Value::BinaryVector)
/// of exactly that many bytes, or the literal input form — a
/// [`Value::List`](crate::value::Value::List) of exactly that many integers each
/// in `[0, 255]` (coerced to bytes by the write path).
/// [`Value::Null`](crate::value::Value::Null) passes.
///
/// # Errors
/// Returns [`VectorDimError::WrongLength`] on a lane-count mismatch,
/// [`VectorDimError::NonNumericElement`] if a list element is not an integer in
/// `[0, 255]`, or [`VectorDimError::NotAVector`] for any other value.
pub fn check_binary_vector_value(
    value: &crate::value::Value,
    dimensions: usize,
) -> Result<(), VectorDimError> {
    use crate::value::Value;

    match value {
        Value::Null => Ok(()),
        Value::BinaryVector(bytes) => {
            if bytes.len() == dimensions {
                Ok(())
            } else {
                Err(VectorDimError::WrongLength {
                    expected: dimensions,
                    actual: bytes.len(),
                })
            }
        }
        Value::List(items) => {
            if items.len() != dimensions {
                return Err(VectorDimError::WrongLength {
                    expected: dimensions,
                    actual: items.len(),
                });
            }
            if let Some(index) = items
                .iter()
                .position(|e| !matches!(e.as_i64(), Some(0..=255)))
            {
                return Err(VectorDimError::NonNumericElement { index });
            }
            Ok(())
        }
        other => Err(VectorDimError::NotAVector {
            actual: value_variant_name(other),
        }),
    }
}

/// Returns a short variant name for a `Value`, used in dimension-mismatch messages.
fn value_variant_name(value: &crate::value::Value) -> &'static str {
    use crate::value::Value;

    match value {
        Value::Null => "Null",
        Value::Bool(_) => "Bool",
        Value::Int(_) => "Int",
        Value::Float(_) => "Float",
        Value::String(_) => "String",
        Value::Bytes(_) => "Bytes",
        Value::List(_) => "List",
        Value::Map(_) => "Map",
        Value::Node(_) => "Node",
        Value::Edge(_) => "Edge",
        Value::Path(_) => "Path",
        Value::Vector(_) => "Vector",
        Value::SparseVector { .. } => "SparseVector",
        Value::BinaryVector(_) => "BinaryVector",
        Value::Temporal(_) => "Temporal",
    }
}

fn default_created_at() -> DateTime<Utc> {
    Utc::now()
}

fn default_state() -> SchemaElementState {
    SchemaElementState::Active
}

fn default_version_1() -> u32 {
    1
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PropertyMeta {
    pub r#type: DataType,
    pub nullable: bool,
    #[serde(default = "default_version_1")]
    pub added_in: u32, // SchemaVersion
    #[serde(default = "default_state")]
    pub state: SchemaElementState,
    #[serde(default)]
    pub generation_expression: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The value an insert stores when it does not name the property (DDL
    /// `DEFAULT`), already in the property's declared form. Evaluated once,
    /// when declared; rows written before it are not backfilled. An explicit
    /// `NULL` in a write is kept as NULL.
    ///
    /// Persisted through the value codec (base64), since untagged serde
    /// would not round-trip temporal or vector values.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "property_default_serde"
    )]
    pub default: Option<crate::value::Value>,
    /// Declared `NOT NULL` while the stored column is nullable.
    ///
    /// `nullable` is the stored column's nullability. A `NOT NULL` property
    /// declared on a label or edge type that already holds rows is stored
    /// nullable, since those rows have no value for it, and this flag records
    /// the declaration: every write after it (a created row, or an update)
    /// must leave the property non-null. Rows that existed at the declaration
    /// keep reading `null` until a write supplies a value. Read it through
    /// [`PropertyMeta::required_on_write`].
    ///
    /// Absent from catalogs written before the flag existed; such a catalog
    /// loads with `false` (the relaxed property is not enforced, as before)
    /// until the property is declared `NOT NULL` again (`SchemaBuilder`
    /// re-applies record it).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub required_for_writes: bool,
}

impl PropertyMeta {
    /// Whether a write must leave this property non-null.
    ///
    /// True for a property declared `NOT NULL`: one stored non-nullable, or
    /// one declared over existing rows ([`Self::required_for_writes`]).
    #[must_use]
    pub fn required_on_write(&self) -> bool {
        !self.nullable || self.required_for_writes
    }
}

/// Serde for [`PropertyMeta::default`]: the value-codec encoding, as base64.
mod property_default_serde {
    use base64::Engine;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(
        value: &Option<crate::value::Value>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(v) => serializer.serialize_some(
                &base64::engine::general_purpose::STANDARD
                    .encode(crate::cypher_value_codec::encode(v)),
            ),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<crate::value::Value>, D::Error> {
        let Some(text) = Option::<String>::deserialize(deserializer)? else {
            return Ok(None);
        };
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(text)
            .map_err(D::Error::custom)?;
        crate::cypher_value_codec::decode(&bytes)
            .map(Some)
            .map_err(D::Error::custom)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LabelMeta {
    pub id: u16, // LabelId
    #[serde(default = "default_created_at")]
    pub created_at: DateTime<Utc>,
    #[serde(default = "default_state")]
    pub state: SchemaElementState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EdgeTypeMeta {
    /// See [`crate::core::edge_type::EdgeTypeId`] for bit-layout details.
    pub id: u32,
    pub src_labels: Vec<String>,
    pub dst_labels: Vec<String>,
    #[serde(default = "default_state")]
    pub state: SchemaElementState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Whether every stored edge of this type is known to carry endpoints its
    /// declaration accepts. Absent in a catalog written before declared
    /// endpoints were enforced, which reads as [`EndpointConformance::Unverified`].
    #[serde(default)]
    pub endpoint_conformance: EndpointConformance,
}

/// What is known about stored edges conforming to their type's declared endpoints.
///
/// The planner narrows an unlabelled endpoint of a typed pattern to the
/// declared labels only when this says no stored edge can violate the
/// declaration; narrowing over a violating edge would silently drop it.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum EndpointConformance {
    /// Nothing is known: a legacy catalog, an edge type whose name may already
    /// label stored edges, or a verification that found violations.
    #[default]
    Unverified,
    /// The edge type was created while writes enforced its declaration, so no
    /// edge of it could ever be written with a violating endpoint.
    Enforced,
    /// A verification pass read every stored edge of the type as of `at` and
    /// found none violating; every write since is enforced.
    Verified {
        /// Start of the verified read; a fork created earlier may hold edges
        /// the pass never saw.
        at: DateTime<Utc>,
    },
}

/// Writer feature: every edge write is checked against its type's declared
/// endpoints, and every label removal that would orphan an edge is refused.
///
/// A binary that enforces endpoints records this in each catalog save
/// ([`Schema::writer_features`]), each snapshot manifest and each WAL segment
/// it writes. A manifest or segment without it may come from an older binary
/// that wrote edges unchecked, so on open the
/// [`EndpointConformance::Enforced`] / [`EndpointConformance::Verified`]
/// records no longer hold (see [`SchemaManager::distrust_all_conformance`]).
pub const WRITER_FEATURE_ENDPOINT_ENFORCEMENT: &str = "endpoint_enforcement";

/// Writer feature: every vertex the bulk writer stores is registered in its
/// label's UID index, as a flush registers the rows it writes.
///
/// It says so of the last writer only. Every manifest this binary saves has it,
/// also one saved before the vertices an older binary loaded are registered;
/// whether they are is [`StoreMark::STORED_UIDS_REGISTERED`].
pub const WRITER_FEATURE_BULK_UID_INDEX: &str = "bulk_uid_index";

/// Writer feature: a `NOT NULL` declared over existing rows is recorded
/// ([`PropertyMeta::required_for_writes`]) and enforced on new writes.
///
/// Older binaries recorded such a declaration as a plain nullable property,
/// so a catalog saved without this feature cannot tell those properties from
/// ones declared nullable. Its first writable open warns once, listing every
/// nullable property as a candidate, and saves the catalog with the feature
/// ([`SchemaManager::unrecorded_not_null_candidates`]).
pub const WRITER_FEATURE_NOT_NULL_DECLARATIONS_RECORDED: &str = "not_null_declarations_recorded";

/// Writer feature: every flushed vertex is registered under the UID of its
/// content as this binary computes it: without nulls and the columns the
/// engine fills.
///
/// Older binaries hashed both, so the UID index may hold such a vertex under a
/// UID nothing computes any more. The same holds after a property of a label
/// was renamed or dropped, which changes the content of its rows where they
/// are: the manifest of that change leaves the feature out. It is a
/// [`StoreMark`]. While the latest manifest lacks it, a UID the index does not
/// hold is looked up by content (`StorageManager::uid_index_is_complete`).
pub const WRITER_FEATURE_CONTENT_UIDS_WITHOUT_NULLS: &str = "content_uids_without_nulls";

/// A writer feature that describes the rows a store holds, not the binary that
/// wrote last.
///
/// An ordinary writer feature is stamped on every manifest. A mark must not be:
/// a store that an older binary wrote does not hold what it says until a repair
/// has run over its rows, and an open may save manifests before that. So a
/// manifest made from one without a mark does not gain it
/// (`SnapshotManager::save_snapshot`). Only a new store has every mark from the
/// start, and only the finished repair adds one to another
/// (`SnapshotManager::publish_marked`). An older binary drops the marks it does
/// not know from the manifests it saves, so its rows are looked at again.
///
/// What records that a repair is done is a mark, never an ordinary feature.
///
/// # Examples
///
/// ```
/// use uni_common::core::schema::{StoreMark, current_writer_features};
///
/// let mut features = current_writer_features();
/// assert!(StoreMark::LEFT_LABELS_RETIRED.is_in(&features));
/// StoreMark::retain_those_in(&mut features, &[]);
/// assert!(!StoreMark::LEFT_LABELS_RETIRED.is_in(&features));
/// assert!(features.iter().any(|f| f == "endpoint_enforcement"));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StoreMark(&'static str);

impl StoreMark {
    /// See [`WRITER_FEATURE_CONTENT_UIDS_WITHOUT_NULLS`]. No repair adds it.
    pub const CONTENT_UIDS_WITHOUT_NULLS: Self = Self(WRITER_FEATURE_CONTENT_UIDS_WITHOUT_NULLS);

    /// Every stored vertex of a declared label is registered in the label's UID
    /// index under its stored UID (`StorageManager::register_missing_uids`).
    pub const STORED_UIDS_REGISTERED: Self = Self("stored_uids_registered");

    /// No label table holds a live row of a vertex that has left the label or
    /// was deleted, unless the repair could not tell
    /// (`StorageManager::retire_left_labels`).
    pub const LEFT_LABELS_RETIRED: Self = Self("left_labels_retired");

    /// The postings of the inverted and sparse indexes hold primary's rows, and
    /// no fork has written them since (`StorageManager::rebuild_shared_postings`).
    pub const POSTINGS_REBUILT: Self = Self("postings_rebuilt");

    /// Every mark.
    pub const ALL: [Self; 4] = [
        Self::CONTENT_UIDS_WITHOUT_NULLS,
        Self::STORED_UIDS_REGISTERED,
        Self::LEFT_LABELS_RETIRED,
        Self::POSTINGS_REBUILT,
    ];

    /// The name of the mark among the writer features.
    #[must_use]
    pub const fn name(self) -> &'static str {
        self.0
    }

    /// Whether `features`, those of a manifest, hold the mark.
    #[must_use]
    pub fn is_in(self, features: &[String]) -> bool {
        features.iter().any(|f| f == self.0)
    }

    /// Adds the mark to `features` if it is not among them.
    pub fn add_to(self, features: &mut Vec<String>) {
        if !self.is_in(features) {
            features.push(self.0.to_owned());
        }
    }

    /// Takes the mark out of `features`.
    pub fn remove_from(self, features: &mut Vec<String>) {
        features.retain(|f| f != self.0);
    }

    /// Takes every mark out of `features` that `source` does not hold.
    pub fn retain_those_in(features: &mut Vec<String>, source: &[String]) {
        for mark in Self::ALL {
            if !mark.is_in(source) {
                mark.remove_from(features);
            }
        }
    }
}

/// The writer features this binary records on what it writes: the ordinary
/// ones, and every [`StoreMark`], which a manifest keeps only if the one it was
/// made from had it.
pub const WRITER_FEATURES: &[&str] = &[
    WRITER_FEATURE_ENDPOINT_ENFORCEMENT,
    WRITER_FEATURE_BULK_UID_INDEX,
    WRITER_FEATURE_NOT_NULL_DECLARATIONS_RECORDED,
    WRITER_FEATURE_CONTENT_UIDS_WITHOUT_NULLS,
    StoreMark::STORED_UIDS_REGISTERED.name(),
    StoreMark::LEFT_LABELS_RETIRED.name(),
    StoreMark::POSTINGS_REBUILT.name(),
];

/// The writer features this binary records, as owned strings.
#[must_use]
pub fn current_writer_features() -> Vec<String> {
    WRITER_FEATURES.iter().map(|f| (*f).to_string()).collect()
}

/// `true` when `features` (read from a catalog, manifest or WAL segment)
/// says its writer enforced declared edge endpoints.
#[must_use]
pub fn writer_enforces_endpoints(features: &[String]) -> bool {
    features
        .iter()
        .any(|f| f == WRITER_FEATURE_ENDPOINT_ENFORCEMENT)
}

/// `true` when `features` (read from a snapshot manifest) says its writer
/// registers every vertex it bulk-loads in its label's UID index. Not whether
/// every stored vertex is: that is [`StoreMark::STORED_UIDS_REGISTERED`].
#[must_use]
pub fn writer_registers_bulk_uids(features: &[String]) -> bool {
    features.iter().any(|f| f == WRITER_FEATURE_BULK_UID_INDEX)
}

/// `true` when `features` (read from a snapshot manifest) says no vertex the
/// manifest covers was registered under a content UID that hashed nulls or the
/// engine's columns.
#[must_use]
pub fn content_uids_leave_out_nulls(features: &[String]) -> bool {
    StoreMark::CONTENT_UIDS_WITHOUT_NULLS.is_in(features)
}

impl EndpointConformance {
    /// `true` when no stored edge of the type can violate its declaration.
    #[must_use]
    pub fn is_conforming(&self) -> bool {
        !matches!(self, Self::Unverified)
    }

    /// Short name for display: `unverified`, `enforced` or `verified`.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Unverified => "unverified",
            Self::Enforced => "enforced",
            Self::Verified { .. } => "verified",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
pub enum ConstraintType {
    Unique {
        properties: Vec<String>,
    },
    Exists {
        property: String,
    },
    Check {
        expression: String,
    },
    /// Composite node key: the property tuple must be unique AND every listed
    /// property must be present (non-null). Equivalent to `Unique` over the tuple
    /// plus `Exists` on each member, enforced together at write time.
    NodeKey {
        properties: Vec<String>,
    },
}

impl ConstraintType {
    /// The property tuple whose combination must be unique.
    ///
    /// Returns `Some` for the uniqueness-enforcing kinds — `Unique` and `NodeKey`
    /// (a node key is a unique tuple plus NOT-NULL) — and `None` otherwise. Lets
    /// the write path share one key-collection/probe path across both kinds.
    #[must_use]
    pub fn unique_properties(&self) -> Option<&[String]> {
        match self {
            ConstraintType::Unique { properties } | ConstraintType::NodeKey { properties } => {
                Some(properties)
            }
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[non_exhaustive]
pub enum ConstraintTarget {
    Label(String),
    EdgeType(String),
}

/// A property as a new declaration of a dropped label or edge type has it.
#[derive(Clone, Debug, PartialEq)]
pub struct RedeclaredProperty {
    /// The property's name.
    pub name: String,
    /// Its declared type.
    pub data_type: DataType,
    /// Whether it is declared without `NOT NULL`.
    pub nullable: bool,
}

/// What a dropped label or edge type left in the catalog
/// ([`Schema::left_by_dropped`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LeftByDropped {
    /// Names of constraints.
    pub constraints: Vec<String>,
    /// Names of indexes.
    pub indexes: Vec<String>,
    /// Properties, in the order they can be dropped in.
    pub properties: Vec<String>,
}

impl LeftByDropped {
    /// Whether nothing is left.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.constraints.is_empty() && self.indexes.is_empty() && self.properties.is_empty()
    }

    /// Takes the constraints and the indexes, not the properties, out of
    /// `schema`.
    fn take_rules_out_of(&self, schema: &mut Schema) {
        schema
            .constraints
            .retain(|c| !self.constraints.contains(&c.name));
        schema
            .indexes
            .retain(|index| !self.indexes.iter().any(|name| name == index.name()));
    }
}

impl ConstraintTarget {
    /// The label or edge-type name the constraint applies to.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            ConstraintTarget::Label(n) | ConstraintTarget::EdgeType(n) => n,
        }
    }

    /// `"label"` or `"edge type"`, for messages.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            ConstraintTarget::Label(_) => "label",
            ConstraintTarget::EdgeType(_) => "edge type",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Constraint {
    pub name: String,
    pub constraint_type: ConstraintType,
    pub target: ConstraintTarget,
    pub enabled: bool,
}

impl Constraint {
    /// Whether `other` states the same rule: the same kind over the same
    /// properties (or expression) of the same target. The name is not
    /// compared.
    #[must_use]
    pub fn same_rule(&self, other: &Constraint) -> bool {
        self.target == other.target && self.constraint_type == other.constraint_type
    }

    /// The name a constraint declared without one is given:
    /// `{target}_{properties}_unique`, `_node_key`, `_exists`, or
    /// `{target}_{property}_check`.
    ///
    /// `{label}_{prop}_unique` is the name `CREATE LABEL ... UNIQUE` has
    /// always given, so the same constraint gets the same name whichever
    /// surface declares it. Distinct rules can share a base name (two CHECK
    /// constraints on one property, or names joined by `_`):
    /// [`Schema::name_new_constraint`] then disambiguates.
    #[must_use]
    pub fn derived_name(target: &ConstraintTarget, constraint_type: &ConstraintType) -> String {
        let t = target.name();
        match constraint_type {
            ConstraintType::Unique { properties } => {
                format!("{t}_{}_unique", properties.join("_"))
            }
            ConstraintType::NodeKey { properties } => {
                format!("{t}_{}_node_key", properties.join("_"))
            }
            ConstraintType::Exists { property } => format!("{t}_{property}_exists"),
            ConstraintType::Check { expression } => {
                match crate::core::check_constraint::supported_property(expression) {
                    Ok(property) => format!("{t}_{property}_check"),
                    Err(_) => format!("{t}_check"),
                }
            }
        }
    }

    /// A stable 64-bit FNV-1a digest of the rule (target kind and name,
    /// constraint kind and its properties or expression), in hex.
    ///
    /// Stable across builds and platforms, unlike `std`'s hasher, because a
    /// derived name is persisted in the catalog.
    fn rule_digest(&self) -> String {
        let mut text = format!("{}\u{1f}{}\u{1f}", self.target.kind(), self.target.name());
        match &self.constraint_type {
            ConstraintType::Unique { properties } => {
                text.push_str("unique\u{1f}");
                text.push_str(&properties.join("\u{1f}"));
            }
            ConstraintType::NodeKey { properties } => {
                text.push_str("node_key\u{1f}");
                text.push_str(&properties.join("\u{1f}"));
            }
            ConstraintType::Exists { property } => {
                text.push_str("exists\u{1f}");
                text.push_str(property);
            }
            ConstraintType::Check { expression } => {
                text.push_str("check\u{1f}");
                text.push_str(expression);
            }
        }
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in text.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        format!("{hash:016x}")
    }
}

/// What [`Schema::name_new_constraint`] decided for a declaration.
#[derive(Clone, Debug)]
pub enum ConstraintDeclaration {
    /// The constraint to record, with its final name.
    Add(Constraint),
    /// The catalog already records it (`IF NOT EXISTS`, or the same unnamed
    /// rule declared again): nothing to do.
    AlreadyRecorded,
}

/// Bidirectional registry for dynamically-assigned schemaless edge type IDs.
///
/// Edge types not defined in the schema are assigned IDs at runtime with
/// bit 31 set (see [`crate::core::edge_type`]). This registry maintains
/// the name-to-ID and ID-to-name mappings for those types.
///
/// # Provisional names
///
/// A name is interned on the per-row write path, before the writing
/// transaction has committed, and its id is shared at once: a concurrent
/// transaction writing the same type resolves the same id, so the two
/// converge. Such a name is *provisional* until an edge of its type lands in
/// the committed store (a transaction's commit merges it, a write outside a
/// transaction applies it, WAL replay or a fork overlay restores it), when it
/// is *published* ([`Self::publish`]). A provisional name is never saved and
/// is not listed by [`Self::names`]; it keeps its id in memory, so a
/// transaction that still holds the id commits under it. A rolled-back
/// transaction's names therefore stay provisional and leave no trace in the
/// catalog. They are not deleted: another open transaction may hold the same
/// id, and deleting the name would orphan its edges (#366 K1).
#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "SavedSchemalessEdgeTypeRegistryOwned")]
pub struct SchemalessEdgeTypeRegistry {
    name_to_id: HashMap<String, u32>,
    id_to_name: HashMap<u32, String>,
    /// Next local ID to assign (0 is reserved for invalid).
    next_local_id: u32,
    /// Ids of names no committed edge uses yet; see the type docs. In memory
    /// only: a loaded catalog holds published names alone.
    #[serde(skip)]
    provisional: std::collections::HashSet<u32>,
}

/// The decoded form of a saved registry, validated into a
/// [`SchemalessEdgeTypeRegistry`] (decode, validate, then publish).
#[derive(Deserialize)]
struct SavedSchemalessEdgeTypeRegistryOwned {
    name_to_id: HashMap<String, u32>,
    id_to_name: HashMap<u32, String>,
    next_local_id: u32,
}

impl TryFrom<SavedSchemalessEdgeTypeRegistryOwned> for SchemalessEdgeTypeRegistry {
    type Error = String;

    /// Refuses a registry whose two maps disagree or that holds an id
    /// outside the schemaless id space; repairs a counter that does not
    /// exceed every held id. A stale counter handed a held id to a second
    /// name, so both types resolved to one name (P3 catalog probe 3).
    fn try_from(saved: SavedSchemalessEdgeTypeRegistryOwned) -> Result<Self, String> {
        if saved.name_to_id.len() != saved.id_to_name.len() {
            return Err(format!(
                "schemaless registry maps disagree: {} names, {} ids",
                saved.name_to_id.len(),
                saved.id_to_name.len()
            ));
        }
        let mut max_local = 0u32;
        for (name, id) in &saved.name_to_id {
            if saved.id_to_name.get(id) != Some(name) {
                return Err(format!(
                    "schemaless registry maps disagree on {name:?} (id {id:#x})"
                ));
            }
            if !is_schemaless_edge_type(*id) || id & MAX_SCHEMA_TYPE_ID == 0 {
                return Err(format!(
                    "schemaless type {name:?} has id {id:#x}, outside the schemaless id space"
                ));
            }
            max_local = max_local.max(id & MAX_SCHEMA_TYPE_ID);
        }
        let next_local_id = saved.next_local_id.max(max_local.saturating_add(1)).max(1);
        if next_local_id != saved.next_local_id {
            tracing::warn!(
                saved = saved.next_local_id,
                repaired = next_local_id,
                "schemaless registry counter did not exceed every held id; repaired"
            );
        }
        Ok(Self {
            name_to_id: saved.name_to_id,
            id_to_name: saved.id_to_name,
            next_local_id,
            provisional: std::collections::HashSet::new(),
        })
    }
}

/// The saved form of a [`SchemalessEdgeTypeRegistry`]: its published names.
#[derive(Serialize)]
struct SavedSchemalessEdgeTypeRegistry<'a> {
    name_to_id: HashMap<&'a str, u32>,
    id_to_name: HashMap<u32, &'a str>,
    next_local_id: u32,
}

impl Serialize for SchemalessEdgeTypeRegistry {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let published = |id: &u32| !self.provisional.contains(id);
        SavedSchemalessEdgeTypeRegistry {
            name_to_id: self
                .name_to_id
                .iter()
                .filter(|(_, id)| published(id))
                .map(|(name, id)| (name.as_str(), *id))
                .collect(),
            id_to_name: self
                .id_to_name
                .iter()
                .filter(|(id, _)| published(id))
                .map(|(id, name)| (*id, name.as_str()))
                .collect(),
            // Ids are never reused, so the counter keeps a provisional id's
            // slot even though its name is not saved.
            next_local_id: self.next_local_id,
        }
        .serialize(serializer)
    }
}

impl SchemalessEdgeTypeRegistry {
    pub fn new() -> Self {
        Self {
            name_to_id: HashMap::new(),
            id_to_name: HashMap::new(),
            next_local_id: 1,
            provisional: std::collections::HashSet::new(),
        }
    }

    /// Returns the schemaless ID for `type_name`, assigning a new one if needed.
    ///
    /// A newly assigned name is provisional until [`Self::publish`]; see the
    /// type docs.
    pub fn get_or_assign_id(&mut self, type_name: &str) -> u32 {
        if let Some(&id) = self.name_to_id.get(type_name) {
            return id;
        }

        // Never hand out a held id, whatever the counter says.
        let mut id = make_schemaless_id(self.next_local_id);
        self.next_local_id += 1;
        while self.id_to_name.contains_key(&id) {
            id = make_schemaless_id(self.next_local_id);
            self.next_local_id += 1;
        }

        self.name_to_id.insert(type_name.to_string(), id);
        self.id_to_name.insert(id, type_name.to_string());
        self.provisional.insert(id);

        id
    }

    /// Marks `type_id` published: an edge of its type is in the committed
    /// store. Returns `true` when it was provisional.
    pub fn publish(&mut self, type_id: u32) -> bool {
        self.provisional.remove(&type_id)
    }

    /// Whether `type_id` names a provisional (not yet committed) type.
    pub fn is_provisional(&self, type_id: u32) -> bool {
        self.provisional.contains(&type_id)
    }

    /// Looks up the edge type name for a schemaless ID.
    pub fn type_name_by_id(&self, type_id: u32) -> Option<&str> {
        self.id_to_name.get(&type_id).map(String::as_str)
    }

    /// Returns `true` if `type_name` has already been assigned a schemaless ID.
    pub fn contains(&self, type_name: &str) -> bool {
        self.name_to_id.contains_key(type_name)
    }

    /// Looks up the schemaless ID for `type_name` (exact match, read-only).
    pub fn id_by_name(&self, type_name: &str) -> Option<u32> {
        self.name_to_id.get(type_name).copied()
    }

    /// Returns all registered schemaless type IDs.
    pub fn all_type_ids(&self) -> Vec<u32> {
        self.id_to_name.keys().copied().collect()
    }

    /// Returns every published schemaless type name, in no particular order.
    ///
    /// Provisional names are left out: no committed edge has their type.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.name_to_id
            .iter()
            .filter(|(_, id)| !self.provisional.contains(id))
            .map(|(name, _)| name.as_str())
    }

    /// Returns every interned schemaless type name, provisional ones included.
    ///
    /// For callers that must cover a type a running transaction may commit
    /// later, such as the datasets a new fork branches.
    pub fn all_names(&self) -> impl Iterator<Item = &str> {
        self.name_to_id.keys().map(String::as_str)
    }

    /// Returns true if the registry has any schemaless types.
    pub fn is_empty(&self) -> bool {
        self.name_to_id.is_empty()
    }
}

impl Default for SchemalessEdgeTypeRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// First virtual (catalog-resolved) label ID. Label IDs in
/// `VIRTUAL_LABEL_ID_START..VIRTUAL_LABEL_ID_SENTINEL` are owned by
/// plugin-registered `CatalogProvider`s and allocated lazily by the
/// planner via `PluginRegistry::register_virtual_label`. Native label
/// allocation (`SchemaManager::add_label`) refuses IDs in this range.
pub const VIRTUAL_LABEL_ID_START: u16 = 0xFF00;
/// Sentinel "no label" marker, kept distinct from any allocatable ID.
pub const VIRTUAL_LABEL_ID_SENTINEL: u16 = 0xFFFF;

/// Returns `true` if `id` is in the virtual (catalog-resolved) range.
#[inline]
pub fn is_virtual_label_id(id: u16) -> bool {
    (VIRTUAL_LABEL_ID_START..VIRTUAL_LABEL_ID_SENTINEL).contains(&id)
}

/// The labels or edge types an entity is known to carry, for resolving a
/// property's declared type with [`Schema::scoped_property_meta`].
#[derive(Clone, Copy, Debug)]
pub enum EntityScope<'a, S> {
    /// The entity carries every one of these: a vertex matched as `(n:A:B)`,
    /// or a relationship of a single named type.
    AllOf(&'a [S]),
    /// The entity carries exactly one of these: `[e:R|Q]`, `(n:A|B)`, or a
    /// traversal target whose declared endpoint labels are these.
    OneOf(&'a [S]),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Schema {
    pub schema_version: u32,
    pub labels: HashMap<String, LabelMeta>,
    pub edge_types: HashMap<String, EdgeTypeMeta>,
    pub properties: HashMap<String, HashMap<String, PropertyMeta>>,
    #[serde(default)]
    pub indexes: Vec<IndexDefinition>,
    #[serde(default)]
    pub constraints: Vec<Constraint>,
    /// Registry for schemaless edge types (dynamically assigned IDs)
    #[serde(default)]
    pub schemaless_registry: SchemalessEdgeTypeRegistry,
    /// Writer features of the binary that saved this catalog (see
    /// [`WRITER_FEATURES`]). Empty in a catalog saved by an older binary.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writer_features: Vec<String>,
    /// Id of a snapshot manifest without writer features that an enforcing
    /// binary found as the latest one on open and accepted as predating it.
    ///
    /// Manifests this binary writes carry [`WRITER_FEATURES`]; one without
    /// them is either this accepted pre-existing state, or an older binary
    /// flushed after it (see [`SchemaManager::distrust_all_conformance`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trusted_unmarked_manifest: Option<String>,
}

impl Schema {
    /// Checks that every label and declared edge type id is held by one name,
    /// and that declared edge type ids stay out of the schemaless id space.
    ///
    /// # Errors
    ///
    /// Describes the first violation.
    pub fn validate_ids(&self) -> Result<()> {
        let mut labels: HashMap<u16, &str> = HashMap::new();
        for (name, meta) in &self.labels {
            if let Some(other) = labels.insert(meta.id, name) {
                return Err(anyhow!(
                    "labels {other:?} and {name:?} share id {}",
                    meta.id
                ));
            }
        }
        let mut types: HashMap<u32, &str> = HashMap::new();
        for (name, meta) in &self.edge_types {
            if is_schemaless_edge_type(meta.id) {
                return Err(anyhow!(
                    "declared edge type {name:?} has id {:#x}, in the schemaless id space",
                    meta.id
                ));
            }
            if let Some(other) = types.insert(meta.id, name) {
                return Err(anyhow!(
                    "edge types {other:?} and {name:?} share id {}",
                    meta.id
                ));
            }
        }
        Ok(())
    }
}

impl Default for Schema {
    fn default() -> Self {
        Self {
            schema_version: 1,
            labels: HashMap::new(),
            edge_types: HashMap::new(),
            properties: HashMap::new(),
            indexes: Vec::new(),
            constraints: Vec::new(),
            schemaless_registry: SchemalessEdgeTypeRegistry::new(),
            writer_features: current_writer_features(),
            trusted_unmarked_manifest: None,
        }
    }
}

impl Schema {
    /// What the schema declares for the nodes that carry `label`.
    ///
    /// A label and an edge type of one name share an entry in
    /// [`Self::properties`]. While only the edge type is declared, that entry
    /// is not about nodes: they are of an undeclared label, hold whatever was
    /// written, and are judged when the label is declared.
    #[must_use]
    pub fn label_properties(&self, label: &str) -> Option<&HashMap<String, PropertyMeta>> {
        self.types_nodes(label)
            .then(|| self.properties.get(label))
            .flatten()
    }

    /// Those of a node's `labels` whose entry in [`Self::properties`] is about
    /// nodes; see [`Self::label_properties`].
    #[must_use]
    pub fn typing_labels<'a>(&self, labels: &'a [String]) -> Cow<'a, [String]> {
        if labels.iter().all(|label| self.types_nodes(label)) {
            return Cow::Borrowed(labels);
        }
        let typing = labels.iter().filter(|label| self.types_nodes(label));
        Cow::Owned(typing.cloned().collect())
    }

    fn types_nodes(&self, label: &str) -> bool {
        self.labels.contains_key(label) || !self.edge_types.contains_key(label)
    }

    /// The first property `entity` declares `NOT NULL` that `props` lacks or
    /// holds as null, in name order.
    ///
    /// `entity` is a label or an edge type; one the catalog does not declare
    /// has no required property. Write paths call this on the row they are
    /// about to store (after DDL `DEFAULT`s are applied) and refuse the write
    /// when it names a property.
    pub fn missing_required_property<'a>(
        &'a self,
        entity: &str,
        props: &crate::Properties,
    ) -> Option<&'a str> {
        let declared = self.properties.get(entity)?;
        let mut missing: Option<&'a str> = None;
        for (name, meta) in declared {
            if meta.required_on_write()
                && props.get(name).is_none_or(crate::Value::is_null)
                && missing.is_none_or(|m| name.as_str() < m)
            {
                missing = Some(name.as_str());
            }
        }
        missing
    }

    /// The properties a new relationship of `edge_type` must be given a value
    /// for, in name order: those declared `NOT NULL` or held to exist by a
    /// constraint, without the ones a `DEFAULT` fills.
    #[must_use]
    pub fn properties_to_supply(&self, edge_type: &str) -> Vec<String> {
        let declared = self.properties.get(edge_type);
        let required = declared
            .into_iter()
            .flatten()
            .filter(|(_, meta)| meta.required_on_write())
            .map(|(name, _)| name);
        let must_exist = self
            .constraints
            .iter()
            .filter(|c| {
                c.enabled && matches!(&c.target, ConstraintTarget::EdgeType(t) if t == edge_type)
            })
            .flat_map(|c| match &c.constraint_type {
                ConstraintType::Exists { property } => std::slice::from_ref(property),
                ConstraintType::NodeKey { properties } => properties.as_slice(),
                _ => &[],
            });
        let has_default = |name: &String| {
            declared
                .and_then(|d| d.get(name))
                .is_some_and(|meta| meta.default.is_some())
        };
        let names: std::collections::BTreeSet<&String> = required
            .chain(must_exist)
            .filter(|name| !has_default(name))
            .collect();
        names.into_iter().cloned().collect()
    }

    /// Fill `props` with the DDL `DEFAULT` of every active property one of
    /// `entities` (labels or edge types) declares and `props` does not name.
    ///
    /// Only an absent key is filled: an explicit `Value::Null` is kept, so a
    /// write can still store NULL in a defaulted property. Defaults are
    /// stored in their declared form, so the filled values need no further
    /// coercion. Returns whether anything was filled.
    pub fn apply_property_defaults<'a>(
        &self,
        entities: impl IntoIterator<Item = &'a str>,
        props: &mut HashMap<String, crate::value::Value>,
    ) -> bool {
        let mut filled = false;
        for entity in entities {
            if !self.declares_active(entity) {
                continue;
            }
            let Some(declared) = self.properties.get(entity) else {
                continue;
            };
            for (name, meta) in declared {
                if let Some(default) = &meta.default
                    && matches!(meta.state, SchemaElementState::Active)
                    && !props.contains_key(name)
                {
                    props.insert(name.clone(), default.clone());
                    filled = true;
                }
            }
        }
        filled
    }

    /// Whether any property of `entities` declares a DDL `DEFAULT`.
    pub fn has_property_defaults<'a>(&self, entities: impl IntoIterator<Item = &'a str>) -> bool {
        entities.into_iter().any(|entity| {
            self.declares_active(entity)
                && self
                    .properties
                    .get(entity)
                    .is_some_and(|props| props.values().any(|m| m.default.is_some()))
        })
    }

    /// Whether `entity` is a label or edge type whose declaration is live.
    /// A dropped one keeps its properties in the catalog (they are tombstoned
    /// with it), but its defaults no longer apply to writes under the name.
    fn declares_active(&self, entity: &str) -> bool {
        let live = |state: &SchemaElementState| matches!(state, SchemaElementState::Active);
        match (self.labels.get(entity), self.edge_types.get(entity)) {
            (Some(label), _) => live(&label.state),
            (None, Some(edge_type)) => live(&edge_type.state),
            (None, None) => true,
        }
    }

    /// Whether the label `name` is declared. One that was dropped is not, though
    /// the catalog keeps its record, which [`Self::resolve_label`] finds.
    #[must_use]
    pub fn declares_label(&self, name: &str) -> bool {
        self.labels.get(name).is_some_and(|m| !m.state.is_dropped())
    }

    /// Whether the edge type `name` is declared; see [`Self::declares_label`].
    #[must_use]
    pub fn declares_edge_type(&self, name: &str) -> bool {
        let meta = self.edge_types.get(name);
        meta.is_some_and(|m| !m.state.is_dropped())
    }

    /// Whether the properties under `name` are only what a dropped label or edge
    /// type left: a new declaration of the name says itself which it has.
    #[must_use]
    pub fn is_only_dropped(&self, name: &str) -> bool {
        (self.labels.contains_key(name) || self.edge_types.contains_key(name))
            && !self.declares_label(name)
            && !self.declares_edge_type(name)
    }

    /// What the dropped label or edge type `target` left behind that a new
    /// declaration of it with `properties` must not find.
    ///
    /// Empty if `target` was not dropped. A property is not named if
    /// `properties` declares it with the type its column has, and the column
    /// can hold what the declaration allows: the column goes on. The properties
    /// of a name that is also declared as the other kind belong to that one.
    #[must_use]
    pub fn left_by_dropped(
        &self,
        target: &ConstraintTarget,
        properties: &[RedeclaredProperty],
    ) -> LeftByDropped {
        let name = target.name();
        let (recorded, declared) = match target {
            ConstraintTarget::Label(_) => {
                (self.labels.contains_key(name), self.declares_label(name))
            }
            ConstraintTarget::EdgeType(_) => (
                self.edge_types.contains_key(name),
                self.declares_edge_type(name),
            ),
        };
        if !recorded || declared {
            return LeftByDropped::default();
        }
        let whole_name = self.is_only_dropped(name);
        let of_target = |t: &ConstraintTarget| t == target || (whole_name && t.name() == name);
        let constraints = self.constraints.iter().filter(|c| of_target(&c.target));
        let of_label = whole_name || matches!(target, ConstraintTarget::Label(_));
        let indexes = self
            .indexes
            .iter()
            .filter(|index| of_label && index.label() == name);
        let mut left: Vec<String> = self
            .properties
            .get(name)
            .filter(|_| whole_name)
            .into_iter()
            .flatten()
            .filter(|(property, meta)| {
                !properties.iter().any(|new| {
                    new.name == **property
                        && new.data_type == meta.r#type
                        && (meta.nullable || !new.nullable)
                        && meta.generation_expression.is_none()
                })
            })
            .map(|(property, _)| property.clone())
            .collect();
        // Those the engine derives first: they are in the way of their source.
        left.sort_by_key(|property| (!property.starts_with('_'), property.clone()));
        LeftByDropped {
            constraints: constraints.map(|c| c.name.clone()).collect(),
            indexes: indexes.map(|index| index.name().to_string()).collect(),
            properties: left,
        }
    }

    /// Takes out of the catalog what `target`, dropped and about to be declared
    /// again, left: its constraints and indexes, and the properties too unless
    /// the name is declared as the other kind.
    fn forget_dropped(&mut self, target: &ConstraintTarget) {
        let left = self.left_by_dropped(target, &[]);
        left.take_rules_out_of(self);
        if self.is_only_dropped(target.name()) {
            self.properties.remove(target.name());
        }
    }

    /// Bumps `schema_version` to invalidate cached query plans.
    ///
    /// Called at the end of every DDL mutation that changes the schema's
    /// shape (labels, edge types, properties, indexes, constraints). The
    /// plan-cache eviction guard keys on `schema_version`, so a stale plan
    /// built against an older shape is discarded once this advances. Uses
    /// wrapping arithmetic: the value is a coarse change token, not a count,
    /// so wraparound only risks a missed eviction after 2^32 DDL operations.
    fn bump_version(&mut self) {
        self.schema_version = self.schema_version.wrapping_add(1);
    }

    /// Returns the label name for a given label ID.
    ///
    /// Performs a linear scan over all labels. This is efficient because
    /// the number of labels in a schema is typically small.
    pub fn label_name_by_id(&self, label_id: u16) -> Option<&str> {
        self.labels
            .iter()
            .find(|(_, meta)| meta.id == label_id)
            .map(|(name, _)| name.as_str())
    }

    /// The declaration that types `prop` on an entity in `scope`, if the
    /// schema pins one.
    ///
    /// A property's declared type belongs to the label or edge type that
    /// declares it, not to the property name: `F.v FLOAT` says nothing about
    /// `v` on a vertex of the undeclared label `S`, which stores whatever was
    /// written. Every place that types a property column ahead of reading it
    /// resolves the type here, from the labels the entity is known to carry,
    /// so none of them can borrow a declaration from an unrelated label.
    ///
    /// - [`EntityScope::AllOf`]: the entity carries every listed label. The
    ///   labels among them that declare `prop` decide; a write coerces under
    ///   each of them, so their declarations must agree to give a type.
    /// - [`EntityScope::OneOf`]: the entity carries exactly one of them. Every
    ///   alternative must declare `prop` at the same type, since a single
    ///   alternative that does not leaves its values untyped.
    ///
    /// For a node, pass those of its labels that [`Self::typing_labels`] gives.
    ///
    /// `None` when the scope is empty, no label in it declares `prop`, or the
    /// declarations disagree. The caller then types the column as the
    /// dynamically typed stored value (`DataType::CypherValue`), which holds
    /// anything a schemaless write can store.
    pub fn scoped_property_meta<S: AsRef<str>>(
        &self,
        scope: EntityScope<'_, S>,
        prop: &str,
    ) -> Option<&PropertyMeta> {
        let declared = |label: &S| self.properties.get(label.as_ref())?.get(prop);
        match scope {
            EntityScope::AllOf(labels) => {
                let mut metas = labels.iter().filter_map(declared);
                let first = metas.next()?;
                metas.all(|m| m.r#type == first.r#type).then_some(first)
            }
            EntityScope::OneOf(labels) => {
                let mut metas = labels.iter().map(declared);
                let first = metas.next()??;
                metas
                    .all(|m| m.is_some_and(|m| m.r#type == first.r#type))
                    .then_some(first)
            }
        }
    }

    /// Returns the label ID for a given label name.
    pub fn label_id_by_name(&self, label_name: &str) -> Option<u16> {
        self.labels.get(label_name).map(|meta| meta.id)
    }

    /// Returns the edge type name for a given type ID.
    ///
    /// Performs a linear scan over all edge types. This is efficient because
    /// the number of edge types in a schema is typically small.
    pub fn edge_type_name_by_id(&self, type_id: u32) -> Option<&str> {
        self.edge_types
            .iter()
            .find(|(_, meta)| meta.id == type_id)
            .map(|(name, _)| name.as_str())
    }

    /// Returns the edge type ID for a given type name.
    pub fn edge_type_id_by_name(&self, type_name: &str) -> Option<u32> {
        self.edge_types.get(type_name).map(|meta| meta.id)
    }

    /// The constraints `after` records that this catalog does not (compared
    /// by name).
    ///
    /// A DDL learns which constraints its draft adds from a dry run
    /// ([`dry_run_draft`]), so it can check them against existing rows before
    /// the catalog changes.
    #[must_use]
    pub fn constraints_added_in(&self, after: &Schema) -> Vec<Constraint> {
        after
            .constraints
            .iter()
            .filter(|c| !self.constraints.iter().any(|b| b.name == c.name))
            .cloned()
            .collect()
    }

    /// Decides what a constraint declaration records against this catalog:
    /// validates it, names it, and reports a rule already recorded.
    ///
    /// Every surface that declares a constraint goes through this (Cypher
    /// `CREATE CONSTRAINT` and `... UNIQUE` property definitions,
    /// `uni.schema.*`, the schema builder), so the rules are one:
    /// - the target must be a declared, active label or edge type: a
    ///   constraint on anything else would never be enforced;
    /// - a UNIQUE / NODE KEY needs at least one property and every one of
    ///   them declared on the target (the uniqueness probe reads the typed
    ///   column); an EXISTS needs a property; a CHECK expression must be in
    ///   the grammar the write path enforces
    ///   ([`crate::core::check_constraint::supported_property`]);
    /// - with no `name`, the name is [`Constraint::derived_name`], or, when a
    ///   different rule already holds that name, the name followed by a digest
    ///   of the rule, so two different rules never share a name;
    /// - the same rule recorded already (under any name) is
    ///   [`ConstraintDeclaration::AlreadyRecorded`] when `if_not_exists`, and
    ///   an error otherwise; a name another rule holds is
    ///   `AlreadyRecorded` when `if_not_exists`, and an error otherwise.
    ///
    /// # Errors
    ///
    /// `UniError::Schema` naming the constraint, why it is refused and what
    /// to do instead.
    pub fn name_new_constraint(
        &self,
        name: Option<&str>,
        target: ConstraintTarget,
        constraint_type: ConstraintType,
        if_not_exists: bool,
    ) -> Result<ConstraintDeclaration> {
        let display = name
            .map(str::to_string)
            .unwrap_or_else(|| Constraint::derived_name(&target, &constraint_type));
        let refuse = |reason: String| -> anyhow::Error {
            crate::UniError::Schema {
                message: format!("cannot create constraint '{display}': {reason}"),
            }
            .into()
        };
        let target_name = target.name();
        let active = |state: &SchemaElementState| matches!(state, SchemaElementState::Active);
        let declared = match &target {
            ConstraintTarget::Label(l) => self.labels.get(l).is_some_and(|m| active(&m.state)),
            ConstraintTarget::EdgeType(t) => {
                self.edge_types.get(t).is_some_and(|m| active(&m.state))
            }
        };
        if !declared {
            let how = match &target {
                ConstraintTarget::Label(_) => format!("CREATE LABEL {target_name} (...)"),
                ConstraintTarget::EdgeType(_) => {
                    format!("CREATE EDGE TYPE {target_name} (...) FROM ... TO ...")
                }
            };
            let hint = match &target {
                ConstraintTarget::Label(_) => self.label_hint(target_name),
                ConstraintTarget::EdgeType(_) => self.edge_type_hint(target_name),
            };
            return Err(refuse(format!(
                "{} '{target_name}' is not declared, and constraints are enforced only on \
                 declared {}s; declare it first ({how}, or the schema builder){hint}",
                target.kind(),
                target.kind()
            )));
        }
        let declared_props = self.properties.get(target_name);
        match &constraint_type {
            ConstraintType::Unique { properties } | ConstraintType::NodeKey { properties } => {
                if properties.is_empty() {
                    return Err(refuse("it names no property".to_string()));
                }
                if let Some(missing) = properties
                    .iter()
                    .find(|p| !declared_props.is_some_and(|d| d.contains_key(*p)))
                {
                    return Err(refuse(format!(
                        "property '{missing}' is not declared on {} '{target_name}', and a \
                         uniqueness constraint is enforced through the declared column; \
                         declare the property first (ALTER ... ADD PROPERTY, or the schema \
                         builder)",
                        target.kind()
                    )));
                }
            }
            ConstraintType::Exists { property } => {
                if property.is_empty() {
                    return Err(refuse("it names no property".to_string()));
                }
            }
            ConstraintType::Check { expression } => {
                crate::core::check_constraint::supported_property(expression).map_err(refuse)?;
            }
        }
        let mut candidate = Constraint {
            name: display.clone(),
            constraint_type,
            target,
            enabled: true,
        };
        if let Some(existing) = self.constraints.iter().find(|c| c.same_rule(&candidate)) {
            if if_not_exists {
                return Ok(ConstraintDeclaration::AlreadyRecorded);
            }
            return Err(refuse(format!(
                "constraint '{}' already states the same rule; drop it first, or use \
                 CREATE CONSTRAINT IF NOT EXISTS",
                existing.name
            )));
        }
        let taken = |n: &str| self.constraints.iter().any(|c| c.name == n);
        if name.is_some() {
            if taken(&display) {
                if if_not_exists {
                    return Ok(ConstraintDeclaration::AlreadyRecorded);
                }
                return Err(refuse(
                    "another constraint has this name; choose another name, or drop that \
                     constraint first"
                        .to_string(),
                ));
            }
            return Ok(ConstraintDeclaration::Add(candidate));
        }
        if taken(&candidate.name) {
            candidate.name = format!("{}_{}", candidate.name, candidate.rule_digest());
            if taken(&candidate.name) {
                return Err(refuse(format!(
                    "the derived name '{}' is taken; give the constraint a name",
                    candidate.name
                )));
            }
        }
        Ok(ConstraintDeclaration::Add(candidate))
    }

    /// The vector index declared on `property` of `label`, whatever the state
    /// of its artifact; an `Online` one first.
    ///
    /// What a declaration says (the metric, the embedding model, the refine
    /// default) holds while the index is built, waits for a rebuild or could
    /// not be built: a search then compares the rows exactly, by the same
    /// metric. Ask [`Self::online_vector_index`] where the artifact itself is
    /// read.
    #[must_use]
    pub fn declared_vector_index(&self, label: &str, property: &str) -> Option<&VectorIndexConfig> {
        online_first(
            self.indexes.iter().filter_map(|idx| match idx {
                IndexDefinition::Vector(config)
                    if config.label == label && config.property == property =>
                {
                    Some(config)
                }
                _ => None,
            }),
            |config| &config.metadata,
        )
    }

    /// The scored sparse-vector index declared on `property` of `label`,
    /// whatever the state of its artifact; an `Online` one first.
    ///
    /// As [`Self::declared_vector_index`]: its embedding model and its IDF
    /// setting hold in every state.
    #[must_use]
    pub fn declared_sparse_index(
        &self,
        label: &str,
        property: &str,
    ) -> Option<&SparseVectorIndexConfig> {
        online_first(
            self.indexes.iter().filter_map(|idx| match idx {
                IndexDefinition::Sparse(config)
                    if config.label == label && config.property == property =>
                {
                    Some(config)
                }
                _ => None,
            }),
            |config| &config.metadata,
        )
    }

    /// The vector index on `property` of `label` whose artifact may be read:
    /// the declared one, if it is `Online`.
    ///
    /// For a caller that reads the artifact itself. For what was declared
    /// (the metric, the model) ask [`Self::declared_vector_index`]: a search
    /// that took the metric from here ranked by another one whenever the
    /// index was not `Online`.
    #[must_use]
    pub fn online_vector_index(&self, label: &str, property: &str) -> Option<&VectorIndexConfig> {
        self.declared_vector_index(label, property)
            .filter(|config| config.metadata.status == IndexStatus::Online)
    }

    /// Returns the full-text index configuration for a given label and property.
    ///
    /// A full-text index covers one or more properties. This returns the config
    /// if the specified property is among the indexed properties.
    pub fn fulltext_index_for_property(
        &self,
        label: &str,
        property: &str,
    ) -> Option<&FullTextIndexConfig> {
        self.indexes.iter().find_map(|idx| {
            if let IndexDefinition::FullText(config) = idx
                && config.label == label
                && config.properties.iter().any(|p| p == property)
                && config.metadata.status == IndexStatus::Online
            {
                return Some(config);
            }
            None
        })
    }

    /// Returns the scalar index a seek on this label/property could use.
    ///
    /// The sibling of [`Self::declared_vector_index`] and friends for the
    /// scalar kinds, so a plan-time caller can ask whether an equality on a
    /// property is backed by an index without reaching for an async catalog
    /// read. Used by the planner to rank candidate pattern anchors (#268).
    ///
    /// A composite index only answers for its **leading** column: a `Hash` over
    /// `(a, b)` cannot seek `a` alone, so matching any member the way
    /// [`Self::fulltext_index_for_property`] does would over-claim. `BTree`
    /// could serve a prefix, but the distinction is not worth a per-kind rule
    /// for a caller that only needs "is a seek plausible here".
    ///
    /// An index that is being rebuilt still answers
    /// ([`ScalarIndexConfig::narrows_lookups`]).
    pub fn scalar_index_for_property(
        &self,
        label: &str,
        property: &str,
    ) -> Option<&ScalarIndexConfig> {
        self.indexes.iter().find_map(|idx| {
            if let IndexDefinition::Scalar(config) = idx
                && config.label == label
                && config.properties.first().is_some_and(|p| p == property)
                && config.narrows_lookups()
            {
                return Some(config);
            }
            None
        })
    }

    /// The declaration of the label `name`, if the schema has one.
    ///
    /// Case matters: `paper` is not `Paper`. Every route that takes a label
    /// (patterns, DDL, bulk loads, procedures, forks, policies) looks it up
    /// here, so that all of them agree on what a name stands for.
    #[must_use]
    pub fn resolve_label(&self, name: &str) -> Option<&LabelMeta> {
        self.labels.get(name)
    }

    /// The declaration of the edge type `name`, if the schema has one.
    ///
    /// Case matters, as for [`Self::resolve_label`]. A type that is written
    /// without a declaration is found by [`Self::edge_type_id_unified`].
    #[must_use]
    pub fn resolve_edge_type(&self, name: &str) -> Option<&EdgeTypeMeta> {
        self.edge_types.get(name)
    }

    /// The declared label an undeclared `name` differs from only in case.
    ///
    /// For a hint ([`Self::label_hint`]), never for a lookup. `None` when
    /// `name` is declared, and when the caller may not be shown the label
    /// ([`names::scope`]).
    #[must_use]
    pub fn label_in_other_case(&self, name: &str) -> Option<&str> {
        if self.labels.contains_key(name) {
            return None;
        }
        let active = |meta: &LabelMeta| matches!(meta.state, SchemaElementState::Active);
        let declared = self.labels.iter().filter(|(_, meta)| active(meta));
        names::in_other_case(
            NameKind::Label,
            name,
            declared.map(|(known, _)| known.as_str()),
        )
    }

    /// The edge type an unknown `name` differs from only in case.
    ///
    /// Knows the declared types and those with committed edges; otherwise as
    /// [`Self::label_in_other_case`].
    #[must_use]
    pub fn edge_type_in_other_case(&self, name: &str) -> Option<&str> {
        if self.edge_type_id_unified(name).is_some() {
            return None;
        }
        let active = |meta: &EdgeTypeMeta| matches!(meta.state, SchemaElementState::Active);
        let declared = self.edge_types.iter().filter(|(_, meta)| active(meta));
        names::in_other_case(
            NameKind::EdgeType,
            name,
            declared
                .map(|(known, _)| known.as_str())
                .chain(self.schemaless_registry.names()),
        )
    }

    /// The end of a message about the undeclared label `name`: which declared
    /// one may be meant, or nothing.
    #[must_use]
    pub fn label_hint(&self, name: &str) -> String {
        names::did_you_mean(self.label_in_other_case(name))
    }

    /// [`Self::label_hint`] for an edge type.
    #[must_use]
    pub fn edge_type_hint(&self, name: &str) -> String {
        names::did_you_mean(self.edge_type_in_other_case(name))
    }

    /// The hint for `name`, which is neither a label nor an edge type.
    #[must_use]
    pub fn label_or_type_hint(&self, name: &str) -> String {
        names::did_you_mean(
            self.label_in_other_case(name)
                .or_else(|| self.edge_type_in_other_case(name)),
        )
    }

    /// The error for the undeclared label `name`.
    #[must_use]
    pub fn label_not_found(&self, name: &str) -> crate::UniError {
        crate::UniError::LabelNotFound {
            label: name.to_owned(),
            similar: self.label_in_other_case(name).map(str::to_owned),
        }
    }

    /// The error for the undeclared edge type `name`.
    #[must_use]
    pub fn edge_type_not_found(&self, name: &str) -> crate::UniError {
        crate::UniError::EdgeTypeNotFound {
            edge_type: name.to_owned(),
            similar: self.edge_type_in_other_case(name).map(str::to_owned),
        }
    }

    /// Returns the edge type ID for `type_name`, checking the schema first
    /// and falling back to the schemaless registry (assigning a new ID if needed).
    ///
    /// Requires `&mut self` because it may assign a new schemaless ID.
    /// Use [`edge_type_id_by_name`](Self::edge_type_id_by_name) for read-only schema lookups.
    pub fn get_or_assign_edge_type_id(&mut self, type_name: &str) -> u32 {
        if let Some(id) = self.edge_type_id_unified(type_name) {
            return id;
        }
        // Reaching here means the type is brand-new to *both* the schema map and
        // the schemaless registry (the early return above mirrors exactly what
        // `edge_type_id_unified` checks). Minting a new schemaless edge type
        // changes the result of `all_edge_type_ids()`, which untyped traversals
        // bake into cached plans keyed on `schema_version`. Bump the version so
        // those stale plans are evicted — otherwise a `MATCH ()-[r]->()` plan
        // built before this type existed silently drops edges of the new type.
        let id = self.schemaless_registry.get_or_assign_id(type_name);
        self.bump_version();
        id
    }

    /// Publishes the schemaless edge types among `type_ids`: edges of theirs
    /// are now in the committed store. Bumps the schema version when any was
    /// provisional, so the next `save_if_dirty` writes the names. Declared
    /// ids and unknown ids are ignored.
    ///
    /// Returns `true` when any id was published.
    pub fn publish_schemaless_edge_types(
        &mut self,
        type_ids: impl IntoIterator<Item = u32>,
    ) -> bool {
        let mut changed = false;
        for id in type_ids {
            if is_schemaless_edge_type(id) {
                changed |= self.schemaless_registry.publish(id);
            }
        }
        if changed {
            self.bump_version();
        }
        changed
    }

    /// Read-only unified exact lookup: schema-defined edge type id, falling
    /// back to an already-assigned schemaless id.
    ///
    /// Mirrors exactly the checks [`Self::get_or_assign_edge_type_id`]
    /// performs before assigning, so a `Some` here means the assigning path
    /// would be a no-op — the basis for `SchemaManager`'s read-lock fast path.
    pub fn edge_type_id_unified(&self, type_name: &str) -> Option<u32> {
        self.edge_type_id_by_name(type_name)
            .or_else(|| self.schemaless_registry.id_by_name(type_name))
    }

    /// Returns the edge type name for `type_id`, checking both the schema
    /// and schemaless registries. Returns an owned `String` because the
    /// name may come from either registry.
    pub fn edge_type_name_by_id_unified(&self, type_id: u32) -> Option<String> {
        if is_schemaless_edge_type(type_id) {
            self.schemaless_registry
                .type_name_by_id(type_id)
                .map(str::to_owned)
        } else {
            self.edge_type_name_by_id(type_id).map(str::to_owned)
        }
    }

    /// Returns all edge type IDs, including both schema-defined and schemaless types.
    /// Used when MATCH queries don't specify an edge type and need to scan all edges.
    ///
    /// Each type once: a type declared over schemaless edges has two ids, and
    /// both read the same stored edges, so only the declared one is listed.
    pub fn all_edge_type_ids(&self) -> Vec<u32> {
        let mut ids: Vec<u32> = self.edge_types.values().map(|m| m.id).collect();
        ids.extend(
            self.schemaless_registry
                .all_type_ids()
                .into_iter()
                .filter(|id| self.current_edge_type_id(*id) == *id),
        );
        ids.sort_unstable();
        ids
    }

    /// Returns the id that edges written under `type_id` have now.
    ///
    /// Differs only for the schemaless id of a type that was declared since:
    /// a buffer filled before the declaration still holds that id.
    #[must_use]
    pub fn current_edge_type_id(&self, type_id: u32) -> u32 {
        if !is_schemaless_edge_type(type_id) {
            return type_id;
        }
        self.schemaless_registry
            .type_name_by_id(type_id)
            .and_then(|name| self.edge_type_id_by_name(name))
            .unwrap_or(type_id)
    }

    /// Returns the schemaless id that edges of the declared `type_id` had
    /// before its declaration, if any were written then.
    #[must_use]
    pub fn schemaless_id_before(&self, type_id: u32) -> Option<u32> {
        if is_schemaless_edge_type(type_id) {
            return None;
        }
        let name = self.edge_type_name_by_id(type_id)?;
        self.schemaless_registry.id_by_name(name)
    }
}

/// What a catalog save expects to replace.
#[derive(Debug, Clone)]
enum StoredCatalog {
    /// Not known: overwrite.
    Unknown,
    /// There was none: create only.
    Absent,
    /// Replace only this version.
    Version(object_store::UpdateVersion),
}

pub struct SchemaManager {
    store: Arc<dyn ObjectStore>,
    path: ObjectStorePath,
    schema: RwLock<Arc<Schema>>,
    /// `schema_version` as of the last successful [`SchemaManager::save`].
    ///
    /// Every mutation that changes the schema's shape ends in
    /// `Schema::bump_version`, so a difference against the live version is
    /// exactly "there are changes that were never written". This is what
    /// [`SchemaManager::save_if_dirty`] tests, so a mint that happens on a
    /// synchronous path can still be persisted later by an asynchronous one.
    persisted_version: AtomicU32,
    /// [`Schema::writer_features`] as the catalog on disk held it when this
    /// manager loaded it; the in-memory schema carries this binary's own
    /// features so every save records them.
    loaded_writer_features: Vec<String>,
    /// The catalog file on the local filesystem, when the store is local;
    /// see [`SchemaManager::set_local_file`].
    local_file: std::sync::OnceLock<std::path::PathBuf>,
    /// The catalog object as this manager last read or wrote it: saves
    /// replace only that version (compare-and-swap), so a stale handle cannot
    /// overwrite another writer's catalog. `None` until known.
    stored: std::sync::Mutex<StoredCatalog>,
    /// Whether the handle may still write; consulted by every save.
    gate: std::sync::RwLock<Option<Arc<dyn crate::core::write_gate::WriteGate>>>,
    /// Orders [`SchemaManager::save`]s: held from reading the catalog to the
    /// end of its write, so writes reach the store in the order their
    /// contents were taken and the last one holds the newest catalog.
    save_order: tokio::sync::Mutex<()>,
    /// Runs before every save; see [`crate::core::write_gate::CatalogPublisher`].
    publisher: std::sync::RwLock<Option<Arc<dyn crate::core::write_gate::CatalogPublisher>>>,
    /// Knows the names plugins serve; see [`SchemaManager::refuse_claimed`].
    /// Weak: the plugin registry behind it knows this manager, too.
    claims: RwLock<Option<Weak<dyn NameClaims>>>,
    /// The bytes of the last save that failed without a verdict (a timeout,
    /// a transport error): it may have landed, and the next save that finds
    /// it stored swaps from it instead of taking it for another writer's.
    unconfirmed: std::sync::Mutex<Option<Vec<u8>>>,
    /// Serializes [`SchemaManager::transact`]s: one DDL's draft, widening,
    /// save and publish complete before the next DDL takes its base.
    ddl_order: tokio::sync::Mutex<()>,
    /// Set when the live catalog holds changes the store lacks although
    /// `schema_version` says otherwise; see [`SchemaManager::transact`]. Set
    /// and cleared only under `save_order`.
    force_dirty: AtomicBool,
    /// A fork's merged view ([`SchemaManager::with_overlay`]). It shares
    /// primary's `path`, so it is never saved: fork schema changes persist
    /// through the fork registry's overlay.
    overlay: bool,
}

impl SchemaManager {
    pub async fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let parent = path
            .parent()
            .ok_or_else(|| anyhow!("Invalid schema path"))?;
        let filename = path
            .file_name()
            .ok_or_else(|| anyhow!("Invalid schema filename"))?
            .to_str()
            .ok_or_else(|| anyhow!("Invalid utf8 filename"))?;

        let store = Arc::new(LocalFileSystem::new_with_prefix(parent)?);
        let obj_path = ObjectStorePath::from(filename);

        Self::load_from_store(store, &obj_path).await
    }

    pub async fn load_from_store(
        store: Arc<dyn ObjectStore>,
        path: &ObjectStorePath,
    ) -> Result<Self> {
        match store.get(path).await {
            Ok(result) => {
                let stored = StoredCatalog::Version(object_store::UpdateVersion {
                    e_tag: result.meta.e_tag.clone(),
                    version: result.meta.version.clone(),
                });
                let bytes = result.bytes().await?;
                let mut schema: Schema = crate::core::stored::parse_stored(path, &bytes)?;
                // Self-heal catalogs that grew super-linearly under the
                // pre-fix `add_index` (issue rustic-ai/uni-db#63). Collapse
                // duplicate index entries by name, keeping the *last*
                // occurrence — matches the upsert semantics in `add_index`
                // and preserves whatever metadata the most recent rebuild
                // wrote. The dedup persists on the next mutation that
                // calls `save()`.
                let original_len = schema.indexes.len();
                if original_len > 0 {
                    let mut seen: std::collections::HashSet<String> =
                        std::collections::HashSet::with_capacity(original_len);
                    let mut dedup: Vec<IndexDefinition> = schema
                        .indexes
                        .iter()
                        .rev()
                        .filter(|idx| seen.insert(idx.name().to_string()))
                        .cloned()
                        .collect();
                    dedup.reverse();
                    if dedup.len() != original_len {
                        tracing::warn!(
                            collapsed = original_len - dedup.len(),
                            kept = dedup.len(),
                            "schema.indexes: collapsed duplicate entries on load (issue #63)"
                        );
                        schema.indexes = dedup;
                    }
                }
                let loaded_version = schema.schema_version;
                let loaded_writer_features =
                    std::mem::replace(&mut schema.writer_features, current_writer_features());
                Ok(Self {
                    store,
                    path: path.clone(),
                    schema: RwLock::new(Arc::new(schema)),
                    persisted_version: AtomicU32::new(loaded_version),
                    loaded_writer_features,
                    local_file: std::sync::OnceLock::new(),
                    stored: std::sync::Mutex::new(stored),
                    gate: std::sync::RwLock::new(None),
                    save_order: tokio::sync::Mutex::new(()),
                    publisher: std::sync::RwLock::new(None),
                    claims: RwLock::new(None),
                    unconfirmed: std::sync::Mutex::new(None),
                    ddl_order: tokio::sync::Mutex::new(()),
                    force_dirty: AtomicBool::new(false),
                    overlay: false,
                })
            }
            Err(object_store::Error::NotFound { .. }) => Ok(Self {
                store,
                path: path.clone(),
                schema: RwLock::new(Arc::new(Schema::default())),
                // Nothing on disk yet, so the default schema counts as
                // unwritten: the first `save_if_dirty` must actually write.
                persisted_version: AtomicU32::new(0),
                loaded_writer_features: current_writer_features(),
                local_file: std::sync::OnceLock::new(),
                stored: std::sync::Mutex::new(StoredCatalog::Absent),
                gate: std::sync::RwLock::new(None),
                save_order: tokio::sync::Mutex::new(()),
                publisher: std::sync::RwLock::new(None),
                claims: RwLock::new(None),
                unconfirmed: std::sync::Mutex::new(None),
                ddl_order: tokio::sync::Mutex::new(()),
                force_dirty: AtomicBool::new(false),
                overlay: false,
            }),
            Err(e) => Err(anyhow::Error::from(e)),
        }
    }

    /// Write the live catalog to the store.
    ///
    /// Saves are ordered: each reads the catalog and writes it while holding
    /// `save_order`, so a save that read the catalog earlier can never land
    /// after one that read it later. Unordered, a save that serialized the
    /// catalog and was then overtaken (by another DDL's save, or by a
    /// snapshot restore installing the snapshot's catalog) overwrote the
    /// newer file with its stale copy. The handle kept serving the newer
    /// catalog, and the next open read the stale one — after a restore, the
    /// pre-restore catalog over storage rewound to the snapshot.
    ///
    /// # Errors
    /// Propagates the object-store write failure, a serialization failure, or
    /// a poisoned schema lock.
    /// Gates every save on `gate`: once it refuses, the catalog is not
    /// written, and a lost compare-and-swap trips it.
    pub fn set_write_gate(&self, gate: Arc<dyn crate::core::write_gate::WriteGate>) {
        if let Ok(mut held) = self.gate.write() {
            *held = Some(gate);
        }
    }

    /// Runs `publisher` before every save.
    pub fn set_catalog_publisher(
        &self,
        publisher: Arc<dyn crate::core::write_gate::CatalogPublisher>,
    ) {
        if let Ok(mut held) = self.publisher.write() {
            *held = Some(publisher);
        }
    }

    /// Asks `claims` about every name a write or a declaration brings in.
    ///
    /// Without it, as in a store opened without a database around it, no
    /// plugin serves anything. A fork's overlay asks what its parent asks.
    pub fn set_name_claims(&self, claims: Weak<dyn NameClaims>) {
        if let Ok(mut held) = self.claims.write() {
            *held = Some(claims);
        }
    }

    fn name_claims(&self) -> Option<Weak<dyn NameClaims>> {
        self.claims.read().ok().and_then(|c| c.clone())
    }

    /// Refuses a write of labels or edge types a plugin serves.
    ///
    /// [`crate::core::name_claims::refuse_claimed`] for writes that are not
    /// planned: a bulk load, an import, a declaration. Call it once for all
    /// the names of one operation, not once per row.
    ///
    /// # Errors
    ///
    /// Names the first one that is claimed.
    pub fn refuse_claimed<'n>(
        &self,
        names: impl IntoIterator<Item = (NameKind, &'n str)>,
        op: &str,
    ) -> crate::Result<()> {
        let Some(claims) = self.name_claims().and_then(|claims| claims.upgrade()) else {
            return Ok(());
        };
        refuse_claimed(&self.schema(), &*claims, names, op, &FreeNames::default())
    }

    fn write_gate(&self) -> Option<Arc<dyn crate::core::write_gate::WriteGate>> {
        self.gate.read().ok().and_then(|g| g.clone())
    }

    pub async fn save(&self) -> Result<()> {
        self.refuse_overlay()?;
        self.before_save().await?;
        let _ordered = self.save_order.lock().await;
        let (content, version) = {
            let schema_guard = acquire_read(&self.schema, "schema")?;
            (
                serde_json::to_string_pretty(&**schema_guard)?,
                schema_guard.schema_version,
            )
        };
        self.put_catalog(content).await?;
        // Recorded only after the PUT succeeds, and it is the version that was
        // actually serialized rather than the live one, so a concurrent bump
        // between the two leaves the manager dirty instead of falsely clean.
        self.persisted_version.store(version, Ordering::Release);
        // The live catalog was read under `save_order`, which a transact's
        // publish also holds, so whatever forced this save is now written.
        self.force_dirty.store(false, Ordering::Release);
        Ok(())
    }

    /// Refuses a write through a fork's merged view, which shares primary's
    /// catalog path: saving it would replace primary's catalog with the
    /// fork's view. Fork schema changes persist through the fork registry.
    fn refuse_overlay(&self) -> Result<()> {
        if self.overlay {
            return Err(anyhow!(
                "schema DDL is not supported on a forked session; use \
                 Session::fork_schema() to add labels or edge types to a fork"
            ));
        }
        Ok(())
    }

    /// The write gate and the publisher, run before every save.
    async fn before_save(&self) -> Result<()> {
        if let Some(gate) = self.write_gate() {
            gate.check()?;
        }
        let publisher = self.publisher.read().ok().and_then(|p| p.clone());
        if let Some(publisher) = publisher {
            publisher.before_save().await?;
        }
        Ok(())
    }

    /// Writes `content` as the catalog, compare-and-swap from the version this
    /// handle last read or wrote. The caller holds `save_order`.
    async fn put_catalog(&self, content: String) -> Result<()> {
        // Test-only seam (no-op without `fail/failpoints`): a save holding a
        // serialized catalog that has not reached the store yet. `return`
        // fails the save as a store error would.
        fail::fail_point!("schema::save::before-put", |_| Err(anyhow!(
            "injected: catalog save failed before the put"
        )));
        let mut expected = self
            .stored
            .lock()
            .map_err(|_| anyhow::anyhow!("schema catalog state poisoned"))?
            .clone();
        let written_bytes = content.clone().into_bytes();
        let bytes = object_store::PutPayload::from(content);
        // At most twice: a second attempt follows adopting this handle's own
        // earlier save, which failed without a verdict and landed.
        let mut written = None;
        for _ in 0..2 {
            match self.save_once(&expected, &bytes, &written_bytes).await? {
                Ok(done) => {
                    written = Some(done);
                    break;
                }
                Err(ours) => expected = ours,
            }
        }
        let written = written
            .ok_or_else(|| anyhow::anyhow!("{}: the compare-and-swap did not settle", self.path))?;
        *self
            .stored
            .lock()
            .map_err(|_| anyhow::anyhow!("schema catalog state poisoned"))? = written;
        Ok(())
    }

    /// Builds a catalog change on a draft and publishes it only if every step
    /// succeeds.
    ///
    /// The steps, in order:
    /// 1. `build` runs on a private copy of the live catalog (a
    ///    [`SchemaDraft`]). An `Err` ends the call; nothing has changed.
    /// 2. When the draft differs from the live catalog, `widen` receives what
    ///    it adds ([`SchemaChangeSet`]) and must give every added property its
    ///    storage column. Storage first, catalog second: a column the catalog
    ///    does not name is invisible, a named column storage lacks is a read
    ///    failure.
    /// 3. The draft is saved, compare-and-swap, as every catalog write is.
    /// 4. The draft replaces the live catalog.
    ///
    /// Any `Err` before step 4 leaves the live catalog and its
    /// `schema_version` exactly as they were, so no later commit's
    /// `save_if_dirty` can persist half a DDL. A draft identical to the live
    /// catalog is not saved again; the call still writes a catalog left dirty
    /// by an earlier change, as every DDL's save did.
    ///
    /// # Concurrency
    ///
    /// Transacts are serialized (`ddl_order`): DDL is rare, and a second
    /// DDL's draft must be taken from the first's published result, or its
    /// widening is computed against a stale base. Synchronous mutators outside
    /// DDL (schemaless edge-type interning on the write path, index build
    /// bookkeeping) are not serialized with it. When one changed the live
    /// catalog after the draft was taken, `build` runs again on the current
    /// catalog at publish time, so neither change is lost, and the catalog is
    /// marked dirty for the next save to write both. `build` must therefore be
    /// repeatable (`FnMut`) and free of side effects. If that second run
    /// fails, the live catalog keeps the concurrent change, the next save
    /// overwrites the saved draft, and the call returns the error.
    ///
    /// # Errors
    ///
    /// The first error of `build`, `widen` or the save. Refused when the draft
    /// declares a label or edge type a plugin serves
    /// ([`Self::refuse_claimed`]), before `widen` runs, and for a fork's
    /// merged view, which shares primary's catalog path: fork schema changes
    /// go through `Session::fork_schema()`.
    pub async fn transact<R, B, W, Fut>(&self, mut build: B, widen: W) -> Result<R>
    where
        B: FnMut(&mut SchemaDraft<'_>) -> Result<R>,
        W: FnOnce(SchemaChangeSet) -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        self.refuse_overlay()?;
        let _ddl = self.ddl_order.lock().await;
        let base = self.schema();
        let mut next = (*base).clone();
        let result = build(&mut SchemaDraft::new(&mut next))?;
        if serde_json::to_value(&*base)? == serde_json::to_value(&next)? {
            self.save_if_dirty().await?;
            return Ok(result);
        }
        let changes = SchemaChangeSet::between(&base, &next);
        self.refuse_claimed(changes.new_names(&base, &next), "declare")?;
        widen(changes).await?;
        self.before_save().await?;
        // Held through the publish: a plain `save` that ran between this put
        // and the swap would write the pre-DDL catalog over the draft and then
        // count the DDL as persisted.
        let _ordered = self.save_order.lock().await;
        let version = next.schema_version;
        self.put_catalog(serde_json::to_string_pretty(&next)?)
            .await?;
        let mut live = acquire_write(&self.schema, "schema")?;
        if Arc::ptr_eq(&live, &base) {
            *live = Arc::new(next);
            self.persisted_version.store(version, Ordering::Release);
            return Ok(result);
        }
        // A synchronous mutator changed the live catalog after the draft was
        // taken. Holding `base` keeps that catalog shared, so any such change
        // replaced the `Arc` and is detected here. Rebuild on the current one.
        let mut rebased = (**live).clone();
        let result = match build(&mut SchemaDraft::new(&mut rebased)) {
            Ok(result) => result,
            Err(e) => {
                // The store holds the draft, the live catalog does not: the
                // next save must write the live one over it.
                self.force_dirty.store(true, Ordering::Release);
                return Err(e);
            }
        };
        *live = Arc::new(rebased);
        self.force_dirty.store(true, Ordering::Release);
        Ok(result)
    }

    /// Runs `op` on the live catalog in place, for the synchronous mutators.
    fn edit<R>(&self, op: impl FnOnce(&mut SchemaDraft<'_>) -> Result<R>) -> Result<R> {
        let mut guard = acquire_write(&self.schema, "schema")?;
        op(&mut SchemaDraft::new(Arc::make_mut(&mut *guard)))
    }

    /// One save attempt: `Ok(Ok(state))` written, `Ok(Err(state))` this
    /// handle's own unconfirmed save found stored (save again from it).
    async fn save_once(
        &self,
        expected: &StoredCatalog,
        bytes: &object_store::PutPayload,
        written_bytes: &[u8],
    ) -> Result<std::result::Result<StoredCatalog, StoredCatalog>> {
        let mode = match expected {
            StoredCatalog::Unknown => object_store::PutMode::Overwrite,
            StoredCatalog::Absent => object_store::PutMode::Create,
            StoredCatalog::Version(v) => object_store::PutMode::Update(v.clone()),
        };
        let unconfirmed = |value: Option<Vec<u8>>| {
            if let Ok(mut held) = self.unconfirmed.lock() {
                *held = value;
            }
        };
        match self
            .store
            .put_opts(&self.path, bytes.clone(), mode.into())
            .await
        {
            Ok(result) => {
                unconfirmed(None);
                Ok(Ok(StoredCatalog::Version(object_store::UpdateVersion {
                    e_tag: result.e_tag,
                    version: result.version,
                })))
            }
            // A local filesystem cannot swap; its OS lock keeps a second
            // writer out instead.
            Err(object_store::Error::NotImplemented { .. })
            | Err(object_store::Error::NotSupported { .. }) => {
                self.store
                    .put(&self.path, bytes.clone())
                    .await
                    .map_err(anyhow::Error::from)?;
                Ok(Ok(StoredCatalog::Unknown))
            }
            Err(object_store::Error::Precondition { .. })
            | Err(object_store::Error::AlreadyExists { .. }) => {
                // Our own earlier attempt may have landed with its response
                // lost, or an earlier save that failed without a verdict.
                if let Ok(current) = self.store.get(&self.path).await {
                    let version = object_store::UpdateVersion {
                        e_tag: current.meta.e_tag.clone(),
                        version: current.meta.version.clone(),
                    };
                    if let Ok(held) = current.bytes().await {
                        if held.as_ref() == written_bytes {
                            unconfirmed(None);
                            return Ok(Ok(StoredCatalog::Version(version)));
                        }
                        let ours = self
                            .unconfirmed
                            .lock()
                            .ok()
                            .is_some_and(|u| u.as_deref() == Some(held.as_ref()));
                        if ours {
                            unconfirmed(None);
                            return Ok(Err(StoredCatalog::Version(version)));
                        }
                    }
                }
                let reason = format!(
                    "{} was changed by another writer since this handle read it",
                    self.path
                );
                if let Some(gate) = self.write_gate() {
                    gate.trip(reason.clone());
                }
                anyhow::bail!("{reason}; this handle's schema change was not saved")
            }
            Err(e) => {
                unconfirmed(Some(written_bytes.to_vec()));
                Err(e.into())
            }
        }
    }

    /// Persists the schema only when it holds changes that were never written.
    ///
    /// The schemaless edge-type registry is interned by
    /// [`SchemaManager::get_or_assign_edge_type_id`], which is synchronous and
    /// runs per row, so it cannot save. Without this the registry is lost on
    /// reopen and every id-keyed read path answers from an empty one: an
    /// untyped `MATCH (a)-[e]-(b)` finds no edges, a pattern comprehension
    /// yields `[]`, and an edge's `edge_type` comes back blank. Storage is
    /// name-addressed, so the loss is silent rather than corrupting.
    ///
    /// # Errors
    /// Propagates the object-store write failure, or a poisoned schema lock.
    pub async fn save_if_dirty(&self) -> Result<()> {
        let live = {
            let schema_guard = acquire_read(&self.schema, "schema")?;
            schema_guard.schema_version
        };
        if live == self.persisted_version.load(Ordering::Acquire)
            && !self.force_dirty.load(Ordering::Acquire)
        {
            return Ok(());
        }
        self.save().await
    }

    pub fn path(&self) -> &ObjectStorePath {
        &self.path
    }

    /// Record where the catalog file lives on the local filesystem, so a
    /// caller that must make a save durable can sync it
    /// ([`SchemaManager::local_file`]). Set once, by the opener of a local
    /// store; later calls are ignored.
    pub fn set_local_file(&self, file: std::path::PathBuf) {
        let _ = self.local_file.set(file);
    }

    /// The catalog file on the local filesystem, or `None` for a remote
    /// store (whose `put` is durable) or a manager no opener described.
    #[must_use]
    pub fn local_file(&self) -> Option<&std::path::Path> {
        self.local_file.get().map(std::path::PathBuf::as_path)
    }

    pub fn schema(&self) -> Arc<Schema> {
        self.schema
            .read()
            .expect("Schema lock poisoned - a thread panicked while holding it")
            .clone()
    }

    /// Normalize function names in an expression to uppercase for case-insensitive matching.
    /// Examples: "lower(email)" -> "LOWER(email)", "trim(name)" -> "TRIM(name)"
    ///
    /// Quoted text is kept: `'a('` and `'A('` are two strings. Earlier versions
    /// changed it, so a stored column may have another name than this gives its
    /// expression, or the name this gives another one: the catalog, not the
    /// name, says which expression a column holds.
    fn normalize_function_names(expr: &str) -> String {
        let mut result = String::with_capacity(expr.len());
        let mut chars = expr.chars().peekable();

        while let Some(ch) = chars.next() {
            if matches!(ch, '\'' | '"' | '`') {
                result.push(ch);
                while let Some(quoted) = chars.next() {
                    result.push(quoted);
                    if quoted == ch {
                        break;
                    }
                    if quoted == '\\' && ch != '`' {
                        result.extend(chars.next());
                    }
                }
            } else if ch.is_alphabetic() {
                // Collect identifier
                let mut ident = String::new();
                ident.push(ch);

                while let Some(&next) = chars.peek() {
                    if next.is_alphanumeric() || next == '_' {
                        ident.push(chars.next().unwrap());
                    } else {
                        break;
                    }
                }

                // If followed by '(', it's a function call - uppercase it
                if chars.peek() == Some(&'(') {
                    result.push_str(&ident.to_uppercase());
                } else {
                    result.push_str(&ident); // Keep property names as-is
                }
            } else {
                result.push(ch);
            }
        }

        result
    }

    /// Generate a consistent internal column name for an expression index.
    /// Uses a hash suffix to ensure uniqueness for different expressions that
    /// might sanitize to the same string (e.g., "a+b" and "a-b" both become "a_b").
    ///
    /// IMPORTANT: Uses FNV-1a hash which is stable across Rust versions and platforms.
    /// DefaultHasher is not guaranteed to be stable and could break persistent data
    /// if the hash changes after a compiler upgrade.
    pub fn generated_column_name(expr: &str) -> String {
        // Normalize function names to uppercase for case-insensitive matching
        let normalized = Self::normalize_function_names(expr);

        let sanitized = normalized
            .replace(|c: char| !c.is_alphanumeric(), "_")
            .trim_matches('_')
            .to_string();

        // FNV-1a 64-bit hash - stable across Rust versions and platforms
        const FNV_OFFSET_BASIS: u64 = 14695981039346656037;
        const FNV_PRIME: u64 = 1099511628211;

        let mut hash = FNV_OFFSET_BASIS;
        for byte in normalized.as_bytes() {
            hash ^= *byte as u64;
            hash = hash.wrapping_mul(FNV_PRIME);
        }

        format!("_gen_{}_{:x}", sanitized, hash)
    }

    /// The catalog as the store holds it now, without making it the live one.
    ///
    /// For a read-only handle, whose live catalog does not follow the writer's
    /// by itself. [`Self::replace_schema`] installs the result.
    ///
    /// # Errors
    ///
    /// The catalog cannot be read or parsed.
    pub async fn stored_schema(&self) -> Result<Schema> {
        let stored = Self::load_from_store(Arc::clone(&self.store), &self.path).await?;
        Ok((*stored.schema()).clone())
    }

    pub fn replace_schema(&self, new_schema: Schema) {
        let mut schema = self
            .schema
            .write()
            .expect("Schema lock poisoned - a thread panicked while holding it");
        *schema = Arc::new(new_schema);
    }

    /// Build a fork-scoped manager whose schema is `primary ⊕ overlay`.
    ///
    /// Used by `UniInner::at_fork` to give a forked session a schema view
    /// that includes any labels/edge-types/properties the fork has
    /// introduced on top of primary. The returned manager owns its own
    /// in-memory `Arc<Schema>` — mutations to it never reach primary's
    /// schema file. The returned manager is *not* intended for `.save()`;
    /// fork-overlay persistence is owned by the registry layer
    /// (`catalog/fork_schemas/{fork_id}.json`).
    ///
    /// In Phase 1 the delta is always empty, so the merge is a clone.
    /// Phase 2 starts populating it when on-the-fly label creation lands.
    #[must_use]
    pub fn with_overlay(&self, overlay: &crate::core::fork::SchemaDelta) -> Arc<Self> {
        let primary = self.schema();
        let merged = if overlay.is_empty() {
            (*primary).clone()
        } else {
            let mut merged = (*primary).clone();
            // A fork-local label or edge type took `max + 1` over the fork's
            // view; primary's later DDL can give that id to another name.
            // Restoring it verbatim put two names under one id, and reads
            // resolved the id to either (P3 catalog probe 1). Data is keyed by
            // name (tables, WAL records), so the name is authoritative: a name
            // primary also declares keeps primary's id, and an overlay id held
            // by another name is replaced with a fresh one. Overlay entries are
            // visited in name order so every open assigns the same ids.
            let mut labels: Vec<&(String, LabelMeta)> = overlay.added_labels.iter().collect();
            labels.sort_by(|a, b| a.0.cmp(&b.0));
            for (name, label) in labels {
                let mut label = label.clone();
                // Dropped on primary, declared by the fork: without what the
                // dropped one was held to.
                let left = merged.left_by_dropped(&ConstraintTarget::Label(name.clone()), &[]);
                left.take_rules_out_of(&mut merged);
                if let Some(primary_meta) = merged.labels.get(name) {
                    label.id = primary_meta.id;
                } else if merged.labels.values().any(|l| l.id == label.id) {
                    label.id = merged.labels.values().map(|l| l.id).max().unwrap_or(0) + 1;
                }
                merged.labels.insert(name.clone(), label);
            }
            let mut types: Vec<&(String, EdgeTypeMeta)> = overlay.added_edge_types.iter().collect();
            types.sort_by(|a, b| a.0.cmp(&b.0));
            for (name, edge_type) in types {
                let mut edge_type = edge_type.clone();
                let left = merged.left_by_dropped(&ConstraintTarget::EdgeType(name.clone()), &[]);
                left.take_rules_out_of(&mut merged);
                if let Some(primary_meta) = merged.edge_types.get(name) {
                    edge_type.id = primary_meta.id;
                } else if merged.edge_types.values().any(|t| t.id == edge_type.id) {
                    edge_type.id = merged
                        .edge_types
                        .values()
                        .map(|t| t.id)
                        .filter(|id| !is_schemaless_edge_type(*id))
                        .max()
                        .unwrap_or(0)
                        + 1;
                }
                merged.edge_types.insert(name.clone(), edge_type);
            }
            for addition in &overlay.added_properties {
                let props = merged.properties.entry(addition.owner.clone()).or_default();
                props.insert(
                    addition.property.clone(),
                    PropertyMeta {
                        r#type: addition.data_type.clone(),
                        nullable: addition.nullable,
                        added_in: merged.schema_version,
                        state: SchemaElementState::Active,
                        generation_expression: None,
                        description: None,
                        default: None,
                        required_for_writes: false,
                    },
                );
            }
            // Fork-interned schemaless edge types get an id in the merged
            // registry. The id is assigned here, not restored: primary may
            // have handed the fork's original id to another name since, so
            // only the name is authoritative (WAL replay remaps by name too).
            // They are committed fork data, so published.
            for name in &overlay.added_schemaless_edge_types {
                let id = merged.get_or_assign_edge_type_id(name);
                merged.publish_schemaless_edge_types([id]);
            }
            merged
        };

        let merged_version = merged.schema_version;
        Arc::new(Self {
            store: self.store.clone(),
            path: self.path.clone(),
            schema: RwLock::new(Arc::new(merged)),
            // A fork's manager shares primary's `path`, so saving it would
            // overwrite primary's catalog with the fork's merged view. Start
            // clean so `save_if_dirty` is a no-op for a fork that changes
            // nothing; the commit path guards the rest by refusing to call it
            // at all for a forked session.
            persisted_version: AtomicU32::new(merged_version),
            loaded_writer_features: self.loaded_writer_features.clone(),
            // Never saved, so never synced.
            local_file: std::sync::OnceLock::new(),
            stored: std::sync::Mutex::new(StoredCatalog::Unknown),
            // The parent's gate: a save through an overlay (which callers
            // never make) is at least refused once the handle may not write.
            gate: std::sync::RwLock::new(self.write_gate()),
            save_order: tokio::sync::Mutex::new(()),
            publisher: std::sync::RwLock::new(None),
            // Whoever writes through the overlay is refused the same names.
            claims: RwLock::new(self.name_claims()),
            unconfirmed: std::sync::Mutex::new(None),
            ddl_order: tokio::sync::Mutex::new(()),
            force_dirty: AtomicBool::new(false),
            overlay: true,
        })
    }

    pub fn next_label_id(&self) -> u16 {
        self.schema()
            .labels
            .values()
            .map(|l| l.id)
            .max()
            .unwrap_or(0)
            + 1
    }

    pub fn next_type_id(&self) -> u32 {
        let max_schema_id = self
            .schema()
            .edge_types
            .values()
            .map(|t| t.id)
            .max()
            .unwrap_or(0);

        // Ensure we stay in schema'd ID space (bit 31 = 0)
        if max_schema_id >= MAX_SCHEMA_TYPE_ID {
            panic!("Schema edge type ID exhaustion");
        }

        max_schema_id + 1
    }

    /// Validate a label or edge-type name at definition time. (L6)
    ///
    /// A name may hold any character and have any length: a table whose name no
    /// file could have is stored under an escaped one, cut behind a hash if it
    /// is long ([`names::escaped`]).
    ///
    /// Public so the fork-create path can apply the same rule as a backstop
    /// over names that entered the schema through an infallible interning
    /// path (e.g. schemaless `get_or_assign_edge_type_id`).
    ///
    /// # Errors
    /// Returns an error if `name` is empty.
    pub fn validate_schema_element_name(kind: &str, name: &str) -> Result<()> {
        if name.is_empty() {
            return Err(anyhow!("{kind} name must not be empty"));
        }
        Ok(())
    }

    /// Applies [`SchemaDraft::add_label`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::add_label`], or when the schema lock is poisoned.
    pub fn add_label(&self, name: &str) -> Result<u16> {
        self.edit(|draft| draft.add_label(name))
    }

    /// Applies [`SchemaDraft::add_label_with_desc`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::add_label_with_desc`], or when the schema lock is poisoned.
    pub fn add_label_with_desc(&self, name: &str, description: Option<String>) -> Result<u16> {
        self.edit(|draft| draft.add_label_with_desc(name, description))
    }

    /// Applies [`SchemaDraft::add_edge_type`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::add_edge_type`], or when the schema lock is poisoned.
    pub fn add_edge_type(
        &self,
        name: &str,
        src_labels: Vec<String>,
        dst_labels: Vec<String>,
    ) -> Result<u32> {
        self.edit(|draft| draft.add_edge_type(name, src_labels, dst_labels))
    }

    /// Applies [`SchemaDraft::add_edge_type_with_desc`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::add_edge_type_with_desc`], or when the schema lock is poisoned.
    pub fn add_edge_type_with_desc(
        &self,
        name: &str,
        src_labels: Vec<String>,
        dst_labels: Vec<String>,
        description: Option<String>,
    ) -> Result<u32> {
        self.edit(|draft| draft.add_edge_type_with_desc(name, src_labels, dst_labels, description))
    }

    /// Applies [`SchemaDraft::set_endpoint_conformance`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::set_endpoint_conformance`], or when the schema lock is poisoned.
    pub fn set_endpoint_conformance(
        &self,
        name: &str,
        conformance: EndpointConformance,
    ) -> Result<()> {
        self.edit(|draft| draft.set_endpoint_conformance(name, conformance))
    }

    /// Distrust every verification that started after `fork_created_at`.
    ///
    /// A fork branches from the parent's data as of its creation. A
    /// verification that started later read the parent, not the fork's base,
    /// so it says nothing about edges the fork inherited or wrote before it --
    /// those fall back to [`EndpointConformance::Unverified`] in the fork's
    /// view. [`EndpointConformance::Enforced`] holds in every branch, since no
    /// edge of such a type was ever written unchecked.
    ///
    /// Returns whether any record changed. The schema version is not bumped,
    /// so a fork's merged view stays clean; a caller persisting the change
    /// saves explicitly.
    ///
    /// # Errors
    /// When the schema lock is poisoned.
    pub fn distrust_verifications_after(&self, fork_created_at: DateTime<Utc>) -> Result<bool> {
        let mut guard = acquire_write(&self.schema, "schema")?;
        let stale = guard.edge_types.values().any(|m| {
            matches!(m.endpoint_conformance, EndpointConformance::Verified { at } if at > fork_created_at)
        });
        if !stale {
            return Ok(false);
        }
        let schema = Arc::make_mut(&mut *guard);
        for meta in schema.edge_types.values_mut() {
            if matches!(meta.endpoint_conformance, EndpointConformance::Verified { at } if at > fork_created_at)
            {
                meta.endpoint_conformance = EndpointConformance::Unverified;
            }
        }
        Ok(true)
    }

    /// [`Schema::writer_features`] of the catalog as loaded from storage.
    #[must_use]
    pub fn loaded_writer_features(&self) -> &[String] {
        &self.loaded_writer_features
    }

    /// The properties that may have lost a `NOT NULL` declaration, as
    /// `Entity.property`, sorted: every active nullable property, when the
    /// catalog as loaded was saved by a binary without
    /// [`WRITER_FEATURE_NOT_NULL_DECLARATIONS_RECORDED`]; empty otherwise.
    ///
    /// Such a binary recorded a `NOT NULL` declared over existing rows as a
    /// nullable property and kept nothing else, so which of these were
    /// declared `NOT NULL` cannot be told from the catalog. None of them is
    /// enforced on writes until the schema is applied again.
    ///
    /// # Errors
    /// When the schema lock is poisoned.
    pub fn unrecorded_not_null_candidates(&self) -> Result<Vec<String>> {
        if self
            .loaded_writer_features
            .iter()
            .any(|f| f == WRITER_FEATURE_NOT_NULL_DECLARATIONS_RECORDED)
        {
            return Ok(Vec::new());
        }
        let schema = acquire_read(&self.schema, "schema")?;
        let mut candidates: Vec<String> = schema
            .properties
            .iter()
            .flat_map(|(entity, props)| {
                props
                    .iter()
                    .filter(|(_, meta)| {
                        meta.nullable
                            && !meta.required_for_writes
                            && meta.state == SchemaElementState::Active
                    })
                    .map(move |(name, _)| format!("{entity}.{name}"))
            })
            .collect();
        candidates.sort();
        Ok(candidates)
    }

    /// The accepted pre-existing unmarked manifest, when the catalog on disk
    /// was saved by an enforcing binary (an older binary's save drops it).
    ///
    /// # Errors
    /// When the schema lock is poisoned.
    pub fn trusted_unmarked_manifest(&self) -> Result<Option<String>> {
        if !writer_enforces_endpoints(&self.loaded_writer_features) {
            return Ok(None);
        }
        Ok(acquire_read(&self.schema, "schema")?
            .trusted_unmarked_manifest
            .clone())
    }

    /// Record `id` as the accepted pre-existing unmarked manifest. Persisted
    /// by the next save; the schema version is not bumped.
    ///
    /// # Errors
    /// When the schema lock is poisoned.
    pub fn set_trusted_unmarked_manifest(&self, id: Option<String>) -> Result<()> {
        let mut guard = acquire_write(&self.schema, "schema")?;
        if guard.trusted_unmarked_manifest != id {
            Arc::make_mut(&mut *guard).trusted_unmarked_manifest = id;
        }
        Ok(())
    }

    /// Set every [`EndpointConformance::Enforced`] and
    /// [`EndpointConformance::Verified`] record to
    /// [`EndpointConformance::Unverified`].
    ///
    /// For storage written by a binary that may not have enforced declared
    /// endpoints: a snapshot manifest or WAL segment without
    /// [`WRITER_FEATURE_ENDPOINT_ENFORCEMENT`]. Returns the edge types that
    /// changed, sorted. The schema version is not bumped (this runs at open,
    /// before any plan exists); a caller persisting the change saves
    /// explicitly.
    ///
    /// # Errors
    /// When the schema lock is poisoned.
    pub fn distrust_all_conformance(&self) -> Result<Vec<String>> {
        let mut guard = acquire_write(&self.schema, "schema")?;
        let mut changed: Vec<String> = guard
            .edge_types
            .iter()
            .filter(|(_, m)| m.endpoint_conformance.is_conforming())
            .map(|(n, _)| n.clone())
            .collect();
        if changed.is_empty() {
            return Ok(changed);
        }
        changed.sort();
        let schema = Arc::make_mut(&mut *guard);
        for name in &changed {
            if let Some(meta) = schema.edge_types.get_mut(name) {
                meta.endpoint_conformance = EndpointConformance::Unverified;
            }
        }
        Ok(changed)
    }

    /// Delegates to [`Schema::get_or_assign_edge_type_id`].
    ///
    /// Read-lock fast path: the type name is almost always already known
    /// (it is constant per statement but resolved per row by the CREATE
    /// executor), and the slow path's write lock + `Arc::make_mut` deep-clones
    /// the whole `Schema` whenever the Arc is shared — which under SSI it
    /// always is. Double-checked: on a miss, `Schema::get_or_assign_edge_type_id`
    /// re-checks under the write lock, so two racing assigners converge on one id.
    pub fn get_or_assign_edge_type_id(&self, type_name: &str) -> u32 {
        {
            let guard = acquire_read(&self.schema, "schema")
                .expect("Schema lock poisoned - a thread panicked while holding it");
            if let Some(id) = guard.edge_type_id_unified(type_name) {
                return id;
            }
        }
        let mut guard = acquire_write(&self.schema, "schema")
            .expect("Schema lock poisoned - a thread panicked while holding it");
        let schema = Arc::make_mut(&mut *guard);
        schema.get_or_assign_edge_type_id(type_name)
    }

    /// [`Self::get_or_assign_edge_type_id`] for a type an edge is about to be
    /// written with: a new name is held to the rule for a declared one.
    ///
    /// # Errors
    /// As [`SchemaManager::validate_schema_element_name`], for a name that is
    /// not known yet.
    ///
    /// # Panics
    /// Panics if the schema lock is poisoned.
    pub fn edge_type_id_for_write(&self, type_name: &str) -> Result<u32> {
        if let Some(id) = self.schema().edge_type_id_unified(type_name) {
            return Ok(id);
        }
        SchemaManager::validate_schema_element_name("Edge type", type_name)?;
        Ok(self.get_or_assign_edge_type_id(type_name))
    }

    /// Publishes the schemaless edge types among `type_ids`; see
    /// [`Schema::publish_schemaless_edge_types`]. Call it once edges of
    /// those types are in the committed store.
    ///
    /// Read-lock fast path: almost every commit publishes nothing new.
    ///
    /// # Panics
    /// Panics if the schema lock is poisoned.
    pub fn publish_schemaless_edge_types(&self, type_ids: &[u32]) {
        {
            let guard = acquire_read(&self.schema, "schema")
                .expect("Schema lock poisoned - a thread panicked while holding it");
            if !type_ids
                .iter()
                .any(|id| guard.schemaless_registry.is_provisional(*id))
            {
                return;
            }
        }
        let mut guard = acquire_write(&self.schema, "schema")
            .expect("Schema lock poisoned - a thread panicked while holding it");
        Arc::make_mut(&mut *guard).publish_schemaless_edge_types(type_ids.iter().copied());
    }

    /// Interns `type_name` for an edge already in the committed store (WAL
    /// replay), so the name is published at once.
    ///
    /// # Panics
    /// Panics if the schema lock is poisoned.
    pub fn get_or_assign_committed_edge_type_id(&self, type_name: &str) -> u32 {
        let id = self.get_or_assign_edge_type_id(type_name);
        self.publish_schemaless_edge_types(&[id]);
        id
    }

    /// Names of every published schemaless (undeclared) edge type: interned
    /// and used by a committed edge. A rolled-back transaction's names are
    /// not among them.
    ///
    /// # Panics
    /// Panics if the schema lock is poisoned.
    #[must_use]
    pub fn schemaless_edge_type_names(&self) -> Vec<String> {
        let schema = acquire_read(&self.schema, "schema")
            .expect("Schema lock poisoned - a thread panicked while holding it");
        schema
            .schemaless_registry
            .names()
            .map(str::to_owned)
            .collect()
    }

    /// Delegates to [`Schema::edge_type_name_by_id_unified`].
    pub fn edge_type_name_by_id_unified(&self, type_id: u32) -> Option<String> {
        let schema = acquire_read(&self.schema, "schema")
            .expect("Schema lock poisoned - a thread panicked while holding it");
        schema.edge_type_name_by_id_unified(type_id)
    }

    /// Applies [`SchemaDraft::add_property`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::add_property`], or when the schema lock is poisoned.
    pub fn add_property(
        &self,
        label_or_type: &str,
        prop_name: &str,
        data_type: DataType,
        nullable: bool,
    ) -> Result<()> {
        self.edit(|draft| draft.add_property(label_or_type, prop_name, data_type, nullable))
    }

    /// Applies [`SchemaDraft::add_property_with_desc`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::add_property_with_desc`], or when the schema lock is poisoned.
    pub fn add_property_with_desc(
        &self,
        label_or_type: &str,
        prop_name: &str,
        data_type: DataType,
        nullable: bool,
        description: Option<String>,
    ) -> Result<()> {
        self.edit(|draft| {
            draft.add_property_with_desc(label_or_type, prop_name, data_type, nullable, description)
        })
    }

    /// Applies [`SchemaDraft::declare_property`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::declare_property`], or when the schema lock is poisoned.
    pub fn declare_property(
        &self,
        label_or_type: &str,
        prop_name: &str,
        data_type: DataType,
        nullable: bool,
        description: Option<String>,
    ) -> Result<bool> {
        self.edit(|draft| {
            draft.declare_property(label_or_type, prop_name, data_type, nullable, description)
        })
    }

    /// Applies [`SchemaDraft::add_internal_property`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::add_internal_property`], or when the schema lock is poisoned.
    pub fn add_internal_property(
        &self,
        label_or_type: &str,
        prop_name: &str,
        data_type: DataType,
        nullable: bool,
    ) -> Result<bool> {
        self.edit(|draft| {
            draft.add_internal_property(label_or_type, prop_name, data_type, nullable)
        })
    }

    /// Applies [`SchemaDraft::add_generated_property`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::add_generated_property`], or when the schema lock is poisoned.
    pub fn add_generated_property(
        &self,
        label_or_type: &str,
        prop_name: &str,
        data_type: DataType,
        expr: String,
    ) -> Result<()> {
        self.edit(|draft| draft.add_generated_property(label_or_type, prop_name, data_type, expr))
    }

    /// Applies [`SchemaDraft::set_label_description`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::set_label_description`], or when the schema lock is poisoned.
    pub fn set_label_description(&self, name: &str, description: Option<String>) -> Result<()> {
        self.edit(|draft| draft.set_label_description(name, description))
    }

    /// Applies [`SchemaDraft::set_edge_type_description`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::set_edge_type_description`], or when the schema lock is poisoned.
    pub fn set_edge_type_description(&self, name: &str, description: Option<String>) -> Result<()> {
        self.edit(|draft| draft.set_edge_type_description(name, description))
    }

    /// Applies [`SchemaDraft::set_property_description`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::set_property_description`], or when the schema lock is poisoned.
    pub fn set_property_description(
        &self,
        entity: &str,
        prop_name: &str,
        description: Option<String>,
    ) -> Result<()> {
        self.edit(|draft| draft.set_property_description(entity, prop_name, description))
    }

    /// Applies [`SchemaDraft::set_property_default`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::set_property_default`], or when the schema lock is poisoned.
    pub fn set_property_default(
        &self,
        entity: &str,
        prop_name: &str,
        default: Option<crate::value::Value>,
    ) -> Result<()> {
        self.edit(|draft| draft.set_property_default(entity, prop_name, default))
    }

    /// Applies [`SchemaDraft::add_index`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::add_index`], or when the schema lock is poisoned.
    pub fn add_index(&self, index_def: IndexDefinition) -> Result<()> {
        self.edit(|draft| draft.add_index(index_def))
    }

    pub fn get_index(&self, name: &str) -> Option<IndexDefinition> {
        let schema = self.schema.read().expect("Schema lock poisoned");
        schema.indexes.iter().find(|i| i.name() == name).cloned()
    }

    /// Applies [`SchemaDraft::update_index_metadata`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::update_index_metadata`], or when the schema lock is poisoned.
    pub fn update_index_metadata(
        &self,
        index_name: &str,
        f: impl FnOnce(&mut IndexMetadata),
    ) -> Result<()> {
        self.edit(|draft| draft.update_index_metadata(index_name, f))
    }

    /// Applies [`SchemaDraft::remove_index`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::remove_index`], or when the schema lock is poisoned.
    pub fn remove_index(&self, name: &str) -> Result<()> {
        self.edit(|draft| draft.remove_index(name))
    }

    /// Applies [`SchemaDraft::add_constraint`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::add_constraint`], or when the schema lock is poisoned.
    pub fn add_constraint(&self, constraint: Constraint) -> Result<()> {
        self.edit(|draft| draft.add_constraint(constraint))
    }

    /// Applies [`SchemaDraft::drop_constraint`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::drop_constraint`], or when the schema lock is poisoned.
    pub fn drop_constraint(&self, name: &str, if_exists: bool) -> Result<()> {
        self.edit(|draft| draft.drop_constraint(name, if_exists))
    }

    /// Applies [`SchemaDraft::drop_property`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::drop_property`], or when the schema lock is poisoned.
    pub fn drop_property(&self, label_or_type: &str, prop_name: &str) -> Result<()> {
        self.edit(|draft| draft.drop_property(label_or_type, prop_name))
    }

    /// Applies [`SchemaDraft::rename_property`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::rename_property`], or when the schema lock is poisoned.
    pub fn rename_property(
        &self,
        label_or_type: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<()> {
        self.edit(|draft| draft.rename_property(label_or_type, old_name, new_name))
    }

    /// Applies [`SchemaDraft::drop_label`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::drop_label`], or when the schema lock is poisoned.
    pub fn drop_label(&self, name: &str, if_exists: bool) -> Result<()> {
        self.edit(|draft| draft.drop_label(name, if_exists))
    }

    /// Applies [`SchemaDraft::drop_edge_type`] to the live catalog in place.
    ///
    /// Outside a DDL only: a DDL builds its change with
    /// [`SchemaManager::transact`] so a failure leaves no trace.
    ///
    /// # Errors
    /// As [`SchemaDraft::drop_edge_type`], or when the schema lock is poisoned.
    pub fn drop_edge_type(&self, name: &str, if_exists: bool) -> Result<()> {
        self.edit(|draft| draft.drop_edge_type(name, if_exists))
    }
}

/// A private copy of the catalog that one DDL is built on.
///
/// [`SchemaManager::transact`] hands a draft to the DDL's closure. Every
/// mutator here changes only the draft; the live catalog changes when the
/// whole DDL has succeeded, its storage has been widened and the catalog
/// has been saved. A DDL that fails part-way therefore leaves no trace, live
/// or on disk.
#[derive(Debug)]
pub struct SchemaDraft<'a> {
    schema: &'a mut Schema,
}

/// What a draft adds over the catalog it was taken from.
///
/// Passed to the `widen` step of [`SchemaManager::transact`], which must give
/// every added property a storage column before the catalog names it
/// ("storage first, catalog second").
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SchemaChangeSet {
    /// Labels the draft declares that the base catalog lacks.
    pub added_labels: Vec<String>,
    /// Edge types the draft declares that the base catalog lacks.
    pub added_edge_types: Vec<String>,
    /// `(entity, property, type)` for every property the draft declares that
    /// the base catalog lacks, sorted.
    pub added_properties: Vec<(String, String, DataType)>,
}

impl SchemaChangeSet {
    /// The additions of `next` over `base`.
    #[must_use]
    pub fn between(base: &Schema, next: &Schema) -> Self {
        let mut added_labels: Vec<String> = next
            .labels
            .keys()
            .filter(|name| {
                !base.labels.contains_key(*name)
                    || (!base.declares_label(name) && next.declares_label(name))
            })
            .cloned()
            .collect();
        added_labels.sort();
        let mut added_edge_types: Vec<String> = next
            .edge_types
            .keys()
            .filter(|name| {
                !base.edge_types.contains_key(*name)
                    || (!base.declares_edge_type(name) && next.declares_edge_type(name))
            })
            .cloned()
            .collect();
        added_edge_types.sort();
        let mut added_properties = Vec::new();
        for (entity, props) in &next.properties {
            let before = base.properties.get(entity);
            for (name, meta) in props {
                if !before.is_some_and(|b| b.contains_key(name)) {
                    added_properties.push((entity.clone(), name.clone(), meta.r#type.clone()));
                }
            }
        }
        added_properties.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        Self {
            added_labels,
            added_edge_types,
            added_properties,
        }
    }

    /// Every label and edge type `next` names and `base` did not.
    ///
    /// Those it declares, and undeclared ones it puts a constraint or an index
    /// on. May repeat a name.
    fn new_names<'s>(&'s self, base: &Schema, next: &'s Schema) -> Vec<(NameKind, &'s str)> {
        let labels = self.added_labels.iter().map(|n| (NameKind::Label, n));
        let types = self
            .added_edge_types
            .iter()
            .map(|n| (NameKind::EdgeType, n));
        let constrained = next
            .constraints
            .iter()
            .filter(|c| !base.constraints.iter().any(|b| b.name == c.name))
            .map(|c| match &c.target {
                ConstraintTarget::Label(n) => (NameKind::Label, n),
                ConstraintTarget::EdgeType(n) => (NameKind::EdgeType, n),
            });
        let indexed = next
            .indexes
            .iter()
            .filter(|i| !base.indexes.iter().any(|b| b.name() == i.name()))
            .map(IndexDefinition::label)
            .filter(|n| next.resolve_edge_type(n).is_none())
            .map(|n| (NameKind::Label, n));
        labels
            .chain(types)
            .chain(constrained)
            .map(|(kind, name)| (kind, name.as_str()))
            .chain(indexed)
            .collect()
    }

    /// Whether the draft adds nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.added_labels.is_empty()
            && self.added_edge_types.is_empty()
            && self.added_properties.is_empty()
    }

    /// Checks that storage was widened for every added property.
    ///
    /// For a DDL that widened storage itself before building its draft (under
    /// the writer's declaration lock): `widened` holds the `(entity,
    /// property)` pairs it widened. A property the draft adds that is not in
    /// it would reach the catalog with no column behind it.
    ///
    /// # Errors
    /// Names the first added property that `widened` does not cover.
    pub fn ensure_widened<'w>(
        &self,
        widened: impl IntoIterator<Item = (&'w str, &'w str)>,
    ) -> Result<()> {
        let widened: std::collections::HashSet<(&str, &str)> = widened.into_iter().collect();
        for (entity, name, _) in &self.added_properties {
            if !widened.contains(&(entity.as_str(), name.as_str())) {
                return Err(anyhow!(
                    "internal: property '{name}' on '{entity}' would enter the catalog \
                     before its storage column was added"
                ));
            }
        }
        Ok(())
    }
}

/// The `widen` step of [`SchemaManager::transact`] for a change that adds no
/// property: refuses a draft that does add one, since nothing widened storage
/// for it.
///
/// # Errors
/// When `changes` adds a property.
pub async fn no_widening(changes: SchemaChangeSet) -> Result<()> {
    changes.ensure_widened(std::iter::empty())
}

impl Schema {
    /// The catalog to read the tables of an earlier snapshot with, whose own
    /// was `then`; `None` when this one, the live catalog, will do.
    ///
    /// The live one will do unless a property has been renamed, dropped or
    /// retyped since: the snapshot's tables have the column it had then. Nor
    /// will it when a name has been declared since. The snapshot may have rows
    /// of a label, and values of a property, from before the declaration, and
    /// they are stored where undeclared ones are: read as declared, the rows
    /// were not found, and the values were refused as of the wrong type.
    ///
    /// An index of the snapshot is kept only where the live catalog has it
    /// with the same configuration, and under the live build status, since
    /// what is stored beside the tables is the live index. An index made since
    /// is kept where the snapshot declares its properties as the live catalog
    /// does.
    #[must_use]
    pub fn as_of(&self, then: &Self) -> Option<Self> {
        let is_live = |entity: &str, name: &str, meta: &PropertyMeta| {
            self.properties
                .get(entity)
                .and_then(|props| props.get(name))
                .is_some_and(|live| live.r#type == meta.r#type)
        };
        let all_live = then
            .properties
            .iter()
            .all(|(entity, props)| props.iter().all(|(name, meta)| is_live(entity, name, meta)));
        let declared_then = |entity: &str, name: &str| {
            let props = then.properties.get(entity);
            props.and_then(|props| props.get(name))
        };
        // Not the engine's own columns, which nobody can have written before.
        let none_since = self
            .labels
            .keys()
            .all(|name| !self.declares_label(name) || then.declares_label(name))
            && self
                .edge_types
                .keys()
                .all(|name| !self.declares_edge_type(name) || then.declares_edge_type(name))
            && self.properties.iter().all(|(entity, props)| {
                props.keys().all(|name| {
                    is_derived_property_name(name) || declared_then(entity, name).is_some()
                })
            });
        if all_live && none_since {
            return None;
        }
        let declared_alike = |index: &IndexDefinition| {
            let entity = index.label();
            then.declares_label(entity) == self.declares_label(entity)
                && index.properties().iter().all(|name| {
                    let live = self.properties.get(entity).and_then(|p| p.get(*name));
                    live.map(|meta| &meta.r#type)
                        == declared_then(entity, name).map(|meta| &meta.r#type)
                })
        };
        let mut read = then.clone();
        read.indexes = self
            .indexes
            .iter()
            .filter(|live| {
                then.indexes.iter().any(|index| live.same_config_as(index)) || declared_alike(live)
            })
            .cloned()
            .collect();
        read.writer_features.clone_from(&self.writer_features);
        read.trusted_unmarked_manifest
            .clone_from(&self.trusted_unmarked_manifest);
        Some(read)
    }

    /// Takes the declaration of `property` of `entity`, and the indexes on it,
    /// out of a view of the catalog that is never saved. The property is read
    /// and written there as an undeclared one.
    pub fn undeclare_in_view(&mut self, entity: &str, property: &str) {
        if let Some(props) = self.properties.get_mut(entity) {
            props.remove(property);
        }
        self.indexes
            .retain(|index| index.label() != entity || !index.properties().contains(&property));
    }

    /// What in the catalog uses `property` of the label or edge type `entity`,
    /// besides its own declaration, in words for a message.
    ///
    /// Indexes (on the property, embedding from it, or filtered by it),
    /// constraints, and generated columns computed from it. A rename or drop
    /// of the property would leave each with a name that means nothing.
    #[must_use]
    pub fn users_of_property(&self, entity: &str, property: &str) -> Vec<String> {
        let mut users = Vec::new();
        for index in self.indexes.iter().filter(|i| i.label() == entity) {
            let embeds = match index {
                IndexDefinition::Vector(c) => c.embedding_config.as_ref(),
                IndexDefinition::Sparse(c) => c.embedding_config.as_ref(),
                _ => None,
            };
            let filter = match index {
                IndexDefinition::Scalar(c) => c.where_clause.as_deref(),
                _ => None,
            };
            if index.properties().contains(&property)
                || embeds.is_some_and(|e| e.source_properties.iter().any(|p| p == property))
                || filter.is_some_and(|text| mentions_name(text, property))
            {
                users.push(format!("index '{}'", index.name()));
            }
        }
        for constraint in &self.constraints {
            let uses = match &constraint.constraint_type {
                ConstraintType::Unique { properties } | ConstraintType::NodeKey { properties } => {
                    properties.iter().any(|p| p == property)
                }
                ConstraintType::Exists { property: p } => p == property,
                ConstraintType::Check { expression } => mentions_name(expression, property),
            };
            if uses && constraint.target.name() == entity {
                users.push(format!("constraint '{}'", constraint.name));
            }
        }
        let columns = self.properties.get(entity).into_iter().flatten();
        let mut generated: Vec<String> = columns
            .filter(|(name, _)| name.as_str() != property)
            .filter_map(|(name, meta)| {
                let expression = meta.generation_expression.as_deref()?;
                mentions_name(expression, property)
                    .then(|| format!("generated column '{name}' ({expression})"))
            })
            .collect();
        generated.sort();
        users.append(&mut generated);
        users
    }
}

/// The first `Online` index of `declared`, else the first one.
fn online_first<'a, T>(
    declared: impl Iterator<Item = &'a T>,
    metadata: fn(&T) -> &IndexMetadata,
) -> Option<&'a T> {
    let mut first = None;
    for config in declared {
        if metadata(config).status == IndexStatus::Online {
            return Some(config);
        }
        first = first.or(Some(config));
    }
    first
}

/// Whether the expression `text` contains `name` as a whole word, or quoted.
///
/// A string literal that spells the name counts too: a use too many is
/// refused with a message, one too few would break the expression.
fn mentions_name(text: &str, name: &str) -> bool {
    text.contains(&format!("`{name}`"))
        || text
            .split(|c: char| !(c.is_alphanumeric() || c == '_'))
            .any(|word| word == name)
}

/// Runs `build` on a private copy of `base` and returns the copy, for a DDL
/// that must know what its draft adds before it transacts.
///
/// `build` is the closure the DDL passes to [`SchemaManager::transact`],
/// which already requires it repeatable and free of side effects. The DDL
/// learns the constraints it adds (`Schema::constraints_added_in`) and
/// checks them against existing rows before the catalog changes.
///
/// # Errors
/// The error of `build`.
pub fn dry_run_draft<R>(
    base: &Schema,
    build: impl FnOnce(&mut SchemaDraft<'_>) -> Result<R>,
) -> Result<Schema> {
    let mut scratch = base.clone();
    build(&mut SchemaDraft::new(&mut scratch))?;
    Ok(scratch)
}

impl<'a> SchemaDraft<'a> {
    /// A draft over `schema`, a copy the caller owns.
    ///
    /// The live catalog is reached only through [`SchemaManager::transact`];
    /// a draft built here changes nothing but `schema`, for checking a change
    /// on a scratch copy.
    pub fn new(schema: &'a mut Schema) -> Self {
        Self { schema }
    }

    /// The catalog as this draft currently holds it.
    #[must_use]
    pub fn schema(&self) -> &Schema {
        self.schema
    }

    /// The index named `name`, as this draft holds it.
    #[must_use]
    pub fn get_index(&self, name: &str) -> Option<IndexDefinition> {
        self.schema
            .indexes
            .iter()
            .find(|i| i.name() == name)
            .cloned()
    }

    /// Delegates to [`Schema::get_or_assign_edge_type_id`].
    pub fn get_or_assign_edge_type_id(&mut self, type_name: &str) -> u32 {
        self.schema.get_or_assign_edge_type_id(type_name)
    }

    /// Replaces the whole draft with `schema` (loading a schema file).
    ///
    /// Decode, validate, then publish: the schema's ids are checked
    /// ([`Schema::validate_ids`]). The schemaless registry is not taken from
    /// the file: schemaless types are identified by name, and their ids are
    /// in use by committed edges, so the draft's live registry is kept and
    /// any name the file lists that it lacks is interned (with a fresh id).
    /// Taking the file's registry let a stale counter, or a file without the
    /// registry, hand a live type's id to a new name.
    ///
    /// # Errors
    ///
    /// When the schema's ids are inconsistent; the draft is unchanged.
    pub fn replace(&mut self, mut schema: Schema) -> Result<()> {
        schema.validate_ids()?;
        let mut registry = self.schema.schemaless_registry.clone();
        let mut file_names: Vec<&str> = schema.schemaless_registry.names().collect();
        file_names.sort_unstable();
        for name in file_names {
            if !registry.contains(name) {
                let id = registry.get_or_assign_id(name);
                registry.publish(id);
            }
        }
        schema.schemaless_registry = registry;
        *self.schema = schema;
        Ok(())
    }

    pub fn add_label(&mut self, name: &str) -> Result<u16> {
        self.add_label_with_desc(name, None)
    }

    pub fn add_label_with_desc(&mut self, name: &str, description: Option<String>) -> Result<u16> {
        SchemaManager::validate_schema_element_name("Label", name)?;
        let schema = &mut *self.schema;
        if schema.declares_label(name) {
            return Err(crate::UniError::LabelAlreadyExists {
                label: name.to_owned(),
            }
            .into());
        }
        if schema.labels.contains_key(name) {
            // Dropped before. The id and the time of the first declaration stay:
            // the tables, and the forks that hold them, are the same.
            schema.forget_dropped(&ConstraintTarget::Label(name.to_owned()));
            let meta = schema
                .labels
                .get_mut(name)
                .ok_or_else(|| anyhow!("Label '{name}' has no record"))?;
            meta.state = SchemaElementState::Active;
            meta.description = description;
            let id = meta.id;
            schema.bump_version();
            return Ok(id);
        }

        let id = schema.labels.values().map(|l| l.id).max().unwrap_or(0) + 1;
        if id >= VIRTUAL_LABEL_ID_START {
            return Err(anyhow!(
                "Native label space exhausted (next id {id:#x} would enter the \
                 virtual range {VIRTUAL_LABEL_ID_START:#x}..{VIRTUAL_LABEL_ID_SENTINEL:#x} \
                 reserved for catalog-resolved labels)"
            ));
        }
        schema.labels.insert(
            name.to_string(),
            LabelMeta {
                id,
                created_at: Utc::now(),
                state: SchemaElementState::Active,
                description,
            },
        );
        // What an edge type of the name declares was not asked of the nodes
        // that carry the label already: `NOT NULL` holds for writes from now
        // on, over a column that takes the rows without a value.
        for (_, meta) in schema.properties.get_mut(name).into_iter().flatten() {
            if !meta.nullable {
                meta.nullable = true;
                meta.required_for_writes = true;
            }
        }
        schema.bump_version();
        Ok(id)
    }

    pub fn add_edge_type(
        &mut self,
        name: &str,
        src_labels: Vec<String>,
        dst_labels: Vec<String>,
    ) -> Result<u32> {
        self.add_edge_type_with_desc(name, src_labels, dst_labels, None)
    }

    pub fn add_edge_type_with_desc(
        &mut self,
        name: &str,
        src_labels: Vec<String>,
        dst_labels: Vec<String>,
        description: Option<String>,
    ) -> Result<u32> {
        SchemaManager::validate_schema_element_name("Edge type", name)?;
        let schema = &mut *self.schema;
        if schema.declares_edge_type(name) {
            return Err(crate::UniError::EdgeTypeAlreadyExists {
                edge_type: name.to_owned(),
            }
            .into());
        }
        if schema.edge_types.contains_key(name) {
            // Dropped before; as for a label.
            schema.forget_dropped(&ConstraintTarget::EdgeType(name.to_owned()));
            let meta = schema
                .edge_types
                .get_mut(name)
                .ok_or_else(|| anyhow!("Edge type '{name}' has no record"))?;
            if meta.src_labels != src_labels || meta.dst_labels != dst_labels {
                // Relationships written since the drop had the earlier endpoints.
                meta.endpoint_conformance = EndpointConformance::Unverified;
            }
            meta.src_labels = src_labels;
            meta.dst_labels = dst_labels;
            meta.state = SchemaElementState::Active;
            meta.description = description;
            let id = meta.id;
            schema.bump_version();
            return Ok(id);
        }

        let id = schema.edge_types.values().map(|t| t.id).max().unwrap_or(0) + 1;

        // Stay in the schema-defined sub-range (bit 31 = 0, and below the
        // virtual reservation `VIRTUAL_EDGE_TYPE_ID_START`) — same bound as
        // `add_edge_type`, so the two entry points cannot disagree on the
        // legal ceiling.
        if id >= VIRTUAL_EDGE_TYPE_ID_START {
            return Err(anyhow!(
                "Native edge type space exhausted (next id {id:#x} would enter the \
                 virtual range {VIRTUAL_EDGE_TYPE_ID_START:#x}..{VIRTUAL_EDGE_TYPE_ID_SENTINEL:#x} \
                 reserved for catalog-resolved edge types)"
            ));
        }

        // A new type's edges are all written under enforcement -- unless the
        // name already labels schemaless edges, which were written unchecked
        // and which the declared type reads by name.
        let endpoint_conformance = if schema.schemaless_registry.id_by_name(name).is_some() {
            EndpointConformance::Unverified
        } else {
            EndpointConformance::Enforced
        };
        schema.edge_types.insert(
            name.to_string(),
            EdgeTypeMeta {
                id,
                src_labels,
                dst_labels,
                state: SchemaElementState::Active,
                description,
                endpoint_conformance,
            },
        );
        schema.bump_version();
        Ok(id)
    }

    /// Record what is known about `name`'s stored edges conforming to its
    /// declared endpoints.
    ///
    /// Bumps the schema version so plans built under the previous state are
    /// not reused.
    ///
    /// # Errors
    /// When `name` is not a declared edge type, or the schema lock is poisoned.
    pub fn set_endpoint_conformance(
        &mut self,
        name: &str,
        conformance: EndpointConformance,
    ) -> Result<()> {
        let schema = &mut *self.schema;
        let Some(meta) = schema.edge_types.get_mut(name) else {
            let hint = schema.edge_type_hint(name);
            return Err(anyhow!("Edge type '{}' not found{hint}", name));
        };
        if meta.endpoint_conformance != conformance {
            meta.endpoint_conformance = conformance;
            schema.bump_version();
        }
        Ok(())
    }

    pub fn add_property(
        &mut self,
        label_or_type: &str,
        prop_name: &str,
        data_type: DataType,
        nullable: bool,
    ) -> Result<()> {
        self.add_property_with_desc(label_or_type, prop_name, data_type, nullable, None)
    }

    pub fn add_property_with_desc(
        &mut self,
        label_or_type: &str,
        prop_name: &str,
        data_type: DataType,
        nullable: bool,
        description: Option<String>,
    ) -> Result<()> {
        validate_property_name(prop_name)?;
        validate_declared_type(&data_type)?;
        let schema = &mut *self.schema;
        let version = schema.schema_version;
        let props = schema
            .properties
            .entry(label_or_type.to_string())
            .or_default();

        if props.contains_key(prop_name) {
            return Err(anyhow!(
                "Property '{}' already exists for '{}'",
                prop_name,
                label_or_type
            ));
        }

        props.insert(
            prop_name.to_string(),
            PropertyMeta {
                r#type: data_type,
                nullable,
                added_in: version,
                state: SchemaElementState::Active,
                generation_expression: None,
                description,
                default: None,
                required_for_writes: false,
            },
        );
        // Bump after stamping `added_in` with the pre-bump `version`.
        schema.bump_version();
        Ok(())
    }

    /// Declares a property, idempotent when an identical declaration already exists.
    ///
    /// The schema-builder counterpart to [`Self::add_property_with_desc`] (which
    /// hard-errors on *any* re-add, as DDL `ALTER` semantics require). Re-applying a
    /// schema is common — every `apply()` re-declares — so an existing property with
    /// the same `data_type` and `nullable` is a no-op (`Ok(false)`; a differing
    /// `description` is ignored as docs-only). A differing type or nullability is a
    /// hard conflict: silently swallowing it let `VECTOR(4)` be "re-declared" as
    /// `VECTOR(8)` while the column stayed 4-dimensional (issue #137).
    ///
    /// Returns `true` if this call newly inserted the property.
    ///
    /// # Errors
    /// Returns an error when the property exists with a different type or nullability
    /// (the message deliberately does not contain "already exists", which callers
    /// historically string-matched to ignore benign re-adds), or when the property
    /// name is invalid.
    pub fn declare_property(
        &mut self,
        label_or_type: &str,
        prop_name: &str,
        data_type: DataType,
        nullable: bool,
        description: Option<String>,
    ) -> Result<bool> {
        validate_property_name(prop_name)?;
        let schema = &mut *self.schema;
        let version = schema.schema_version;
        let props = schema
            .properties
            .entry(label_or_type.to_string())
            .or_default();

        if let Some(existing) = props.get(prop_name) {
            if existing.r#type == data_type && existing.nullable == nullable {
                return Ok(false); // identical re-declaration (idempotent)
            }
            return Err(anyhow!(
                "Property '{}' on '{}' is declared as {:?} (nullable: {}); cannot re-declare \
                 as {:?} (nullable: {}). Property types are immutable — use a new property \
                 name or migrate the data",
                prop_name,
                label_or_type,
                existing.r#type,
                existing.nullable,
                data_type,
                nullable
            ));
        }

        validate_declared_type(&data_type)?;
        props.insert(
            prop_name.to_string(),
            PropertyMeta {
                r#type: data_type,
                nullable,
                added_in: version,
                state: SchemaElementState::Active,
                generation_expression: None,
                description,
                default: None,
                required_for_writes: false,
            },
        );
        // Bump after stamping `added_in` with the pre-bump `version`.
        schema.bump_version();
        Ok(true)
    }

    /// Register an INTERNAL property (underscore-prefixed name allowed) that is
    /// materialised by the storage layer, not written by the user — e.g. the MUVERA
    /// `__fde_*` derived column. Bypasses the user-facing underscore-prefix rule but
    /// still rejects storage-layer name collisions. Idempotent: a no-op if the property
    /// already exists with the same type (so re-creating an index is safe).
    ///
    /// Returns `true` if this call newly inserted the property, `false` if it already
    /// existed (idempotent). The check-and-insert is atomic under the schema write lock,
    /// so for concurrent callers exactly one observes `true` — letting callers gate
    /// expensive one-time work (e.g. the MUVERA backfill) on the winner.
    pub fn add_internal_property(
        &mut self,
        label_or_type: &str,
        prop_name: &str,
        data_type: DataType,
        nullable: bool,
    ) -> Result<bool> {
        validate_reserved_property_name(prop_name)?;
        let schema = &mut *self.schema;
        let version = schema.schema_version;
        let props = schema
            .properties
            .entry(label_or_type.to_string())
            .or_default();

        if let Some(existing) = props.get(prop_name) {
            if existing.r#type == data_type {
                return Ok(false); // already present (idempotent re-registration)
            }
            return Err(anyhow!(
                "Internal property '{}' already exists for '{}' with a different type",
                prop_name,
                label_or_type
            ));
        }

        props.insert(
            prop_name.to_string(),
            PropertyMeta {
                r#type: data_type,
                nullable,
                added_in: version,
                state: SchemaElementState::Active,
                generation_expression: None,
                description: None,
                default: None,
                required_for_writes: false,
            },
        );
        schema.bump_version();
        Ok(true)
    }

    pub fn add_generated_property(
        &mut self,
        label_or_type: &str,
        prop_name: &str,
        data_type: DataType,
        expr: String,
    ) -> Result<()> {
        // System-generated `_gen_*` columns bypass the underscore-prefix rule
        // but must still avoid storage-layer column-name collisions.
        validate_reserved_property_name(prop_name)?;
        let schema = &mut *self.schema;
        let version = schema.schema_version;
        let props = schema
            .properties
            .entry(label_or_type.to_string())
            .or_default();

        if props.contains_key(prop_name) {
            return Err(anyhow!("Property '{}' already exists", prop_name));
        }

        props.insert(
            prop_name.to_string(),
            PropertyMeta {
                r#type: data_type,
                nullable: true,
                added_in: version,
                state: SchemaElementState::Active,
                generation_expression: Some(expr),
                description: None,
                default: None,
                required_for_writes: false,
            },
        );
        // Bump after stamping `added_in` with the pre-bump `version`.
        schema.bump_version();
        Ok(())
    }

    pub fn set_label_description(&mut self, name: &str, description: Option<String>) -> Result<()> {
        let schema = &mut *self.schema;
        let Some(meta) = schema.labels.get_mut(name) else {
            let hint = schema.label_hint(name);
            return Err(anyhow!("Label '{}' does not exist{hint}", name));
        };
        meta.description = description;
        Ok(())
    }

    pub fn set_edge_type_description(
        &mut self,
        name: &str,
        description: Option<String>,
    ) -> Result<()> {
        let schema = &mut *self.schema;
        let Some(meta) = schema.edge_types.get_mut(name) else {
            let hint = schema.edge_type_hint(name);
            return Err(anyhow!("Edge type '{}' does not exist{hint}", name));
        };
        meta.description = description;
        Ok(())
    }

    pub fn set_property_description(
        &mut self,
        entity: &str,
        prop_name: &str,
        description: Option<String>,
    ) -> Result<()> {
        let schema = &mut *self.schema;
        let Some(props) = schema.properties.get_mut(entity) else {
            let hint = schema.label_or_type_hint(entity);
            return Err(anyhow!("Entity '{}' does not exist{hint}", entity));
        };
        let meta = props
            .get_mut(prop_name)
            .ok_or_else(|| anyhow!("Property '{}' does not exist on '{}'", prop_name, entity))?;
        meta.description = description;
        Ok(())
    }

    /// Set (or clear) the DDL `DEFAULT` of a declared property. `default`
    /// must already be in the property's declared form.
    pub fn set_property_default(
        &mut self,
        entity: &str,
        prop_name: &str,
        default: Option<crate::value::Value>,
    ) -> Result<()> {
        let schema = &mut *self.schema;
        let Some(props) = schema.properties.get_mut(entity) else {
            let hint = schema.label_or_type_hint(entity);
            return Err(anyhow!("Entity '{}' does not exist{hint}", entity));
        };
        let meta = props
            .get_mut(prop_name)
            .ok_or_else(|| anyhow!("Property '{}' does not exist on '{}'", prop_name, entity))?;
        meta.default = default;
        schema.bump_version();
        Ok(())
    }

    /// Record whether a declared property is required on write while its
    /// stored column is nullable ([`PropertyMeta::required_for_writes`]).
    ///
    /// For a `NOT NULL` property declared over existing rows: the property is
    /// added nullable (those rows have no value), then marked here so every
    /// later write is held to it. A no-op when the flag already has that value.
    ///
    /// # Errors
    ///
    /// The entity or the property is not declared, or `required` is asked of
    /// a property whose stored column is non-nullable (its storage already
    /// requires it).
    pub fn set_required_for_writes(
        &mut self,
        entity: &str,
        prop_name: &str,
        required: bool,
    ) -> Result<()> {
        let schema = &mut *self.schema;
        let Some(props) = schema.properties.get_mut(entity) else {
            let hint = schema.label_or_type_hint(entity);
            return Err(anyhow!("Entity '{}' does not exist{hint}", entity));
        };
        let meta = props
            .get_mut(prop_name)
            .ok_or_else(|| anyhow!("Property '{}' does not exist on '{}'", prop_name, entity))?;
        if required && !meta.nullable {
            return Err(anyhow!(
                "Property '{}' on '{}' is stored NOT NULL; it cannot also be marked \
                 required over a nullable column",
                prop_name,
                entity
            ));
        }
        if meta.required_for_writes != required {
            meta.required_for_writes = required;
            schema.bump_version();
        }
        Ok(())
    }

    /// Register an index definition on the schema, **upsert by name**.
    ///
    /// If an index with the same `IndexDefinition::name()` already exists, it
    /// is replaced in place; otherwise the def is appended. Idempotent under
    /// repeat invocation, which makes `SchemaBuilder::apply()` re-applicable
    /// without bloating `schema.indexes` and lets the rebuild epilogue inside
    /// every `IndexManager::create_*_index` re-record metadata updates without
    /// duplicating entries (issue rustic-ai/uni-db#63).
    pub fn add_index(&mut self, mut index_def: IndexDefinition) -> Result<()> {
        let schema = &mut *self.schema;
        // A scalar index's key is chosen from its property's declared type
        // here, where every declaration path registers it. A new index on a
        // column type it cannot index is refused (#356). One already in the
        // catalog is still accepted as it is: an existing catalog must open,
        // and the build records it `Failed`.
        if let Some(clash) = schema.index_name_clash(&index_def) {
            return Err(anyhow!(
                "Cannot create index '{}': {clash}",
                index_def.name()
            ));
        }
        if let IndexDefinition::Scalar(cfg) = &mut index_def {
            let mut resolved = cfg.clone();
            match schema.resolve_scalar_index(&mut resolved) {
                Ok(()) => *cfg = resolved,
                Err(reason) if !schema.records_scalar_index(cfg) => {
                    return Err(anyhow!("Cannot create index '{}': {reason}", cfg.name));
                }
                Err(_) => {}
            }
        }
        if let Some(existing) = schema
            .indexes
            .iter_mut()
            .find(|i| i.name() == index_def.name())
        {
            *existing = index_def;
        } else {
            schema.indexes.push(index_def);
        }
        schema.bump_version();
        Ok(())
    }

    /// Updates the lifecycle metadata for an index by name.
    ///
    /// The closure receives a mutable reference to the index's `IndexMetadata`,
    /// allowing callers to update status, timestamps, etc.
    pub fn update_index_metadata(
        &mut self,
        index_name: &str,
        f: impl FnOnce(&mut IndexMetadata),
    ) -> Result<()> {
        let schema = &mut *self.schema;
        let idx = schema
            .indexes
            .iter_mut()
            .find(|i| i.name() == index_name)
            .ok_or_else(|| anyhow!("Index '{}' not found", index_name))?;
        f(idx.metadata_mut());
        Ok(())
    }

    pub fn remove_index(&mut self, name: &str) -> Result<()> {
        let schema = &mut *self.schema;
        if let Some(pos) = schema.indexes.iter().position(|i| i.name() == name) {
            schema.indexes.remove(pos);
            schema.bump_version();
            Ok(())
        } else {
            Err(crate::UniError::IndexNotFound {
                index: name.to_owned(),
            }
            .into())
        }
    }

    pub fn add_constraint(&mut self, constraint: Constraint) -> Result<()> {
        let schema = &mut *self.schema;
        if schema.constraints.iter().any(|c| c.name == constraint.name) {
            return Err(anyhow!("Constraint '{}' already exists", constraint.name));
        }
        schema.constraints.push(constraint);
        schema.bump_version();
        Ok(())
    }

    pub fn drop_constraint(&mut self, name: &str, if_exists: bool) -> Result<()> {
        let schema = &mut *self.schema;
        if let Some(pos) = schema.constraints.iter().position(|c| c.name == name) {
            schema.constraints.remove(pos);
            schema.bump_version();
            Ok(())
        } else if if_exists {
            Ok(())
        } else {
            Err(anyhow!("Constraint '{}' not found", name))
        }
    }

    pub fn drop_property(&mut self, label_or_type: &str, prop_name: &str) -> Result<()> {
        let schema = &mut *self.schema;
        let Some(props) = schema.properties.get_mut(label_or_type) else {
            let hint = schema.label_or_type_hint(label_or_type);
            return Err(anyhow!(
                "Label or Edge Type '{label_or_type}' not found{hint}"
            ));
        };
        if props.remove(prop_name).is_none() {
            return Err(anyhow!(
                "Property '{}' not found for '{}'",
                prop_name,
                label_or_type
            ));
        }
        schema.bump_version();
        Ok(())
    }

    pub fn rename_property(
        &mut self,
        label_or_type: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<()> {
        // Validate the new name like declare_property/add_property do — otherwise
        // a rename bypasses the reserved-storage-column guard and the leading-
        // underscore rule, letting a user property collide with an internal Arrow
        // column (e.g. `_vid`, `src_vid`, `overflow_json`).
        validate_property_name(new_name)?;
        let schema = &mut *self.schema;
        let Some(props) = schema.properties.get_mut(label_or_type) else {
            let hint = schema.label_or_type_hint(label_or_type);
            return Err(anyhow!(
                "Label or Edge Type '{label_or_type}' not found{hint}"
            ));
        };
        let Some(meta) = props.remove(old_name) else {
            return Err(anyhow!(
                "Property '{}' not found for '{}'",
                old_name,
                label_or_type
            ));
        };
        if props.contains_key(new_name) {
            // Rollback removal? Or just error.
            props.insert(old_name.to_string(), meta); // Restore
            return Err(anyhow!("Property '{}' already exists", new_name));
        }
        props.insert(new_name.to_string(), meta);
        schema.bump_version();
        Ok(())
    }

    /// Drops the label `name`. One that was dropped before does not exist.
    ///
    /// # Errors
    /// The label does not exist, unless `if_exists`.
    pub fn drop_label(&mut self, name: &str, if_exists: bool) -> Result<()> {
        let schema = &mut *self.schema;
        let label = schema.labels.get_mut(name);
        if let Some(label_meta) = label.filter(|meta| !meta.state.is_dropped()) {
            label_meta.state = SchemaElementState::Tombstone { since: Utc::now() };
            // Do not remove properties; they are implicitly tombstoned by the label
            schema.bump_version();
            Ok(())
        } else if if_exists {
            Ok(())
        } else {
            Err(anyhow!(
                "Label '{name}' not found{}",
                schema.label_hint(name)
            ))
        }
    }

    /// Drops the edge type `name`. One that was dropped before does not exist.
    ///
    /// # Errors
    /// The edge type does not exist, unless `if_exists`.
    pub fn drop_edge_type(&mut self, name: &str, if_exists: bool) -> Result<()> {
        let schema = &mut *self.schema;
        let edge_type = schema.edge_types.get_mut(name);
        if let Some(edge_meta) = edge_type.filter(|meta| !meta.state.is_dropped()) {
            edge_meta.state = SchemaElementState::Tombstone { since: Utc::now() };
            // Do not remove properties; they are implicitly tombstoned by the edge type
            schema.bump_version();
            Ok(())
        } else if if_exists {
            Ok(())
        } else {
            Err(anyhow!(
                "Edge Type '{name}' not found{}",
                schema.edge_type_hint(name)
            ))
        }
    }
}

/// Validate identifier names to prevent injection and ensure compatibility.
pub fn validate_identifier(name: &str) -> Result<()> {
    // Length check
    if name.is_empty() || name.len() > 64 {
        return Err(anyhow!("Identifier '{}' must be 1-64 characters", name));
    }

    // First character must be letter or underscore
    let first = name.chars().next().unwrap();
    if !first.is_alphabetic() && first != '_' {
        return Err(anyhow!(
            "Identifier '{}' must start with letter or underscore",
            name
        ));
    }

    // Remaining characters: alphanumeric or underscore
    if !name.chars().all(|c| c.is_alphanumeric() || c == '_') {
        return Err(anyhow!(
            "Identifier '{}' must contain only alphanumeric and underscore",
            name
        ));
    }

    // Reserved words
    const RESERVED: &[&str] = &[
        "MATCH", "CREATE", "DELETE", "SET", "RETURN", "WHERE", "MERGE", "CALL", "YIELD", "WITH",
        "UNION", "ORDER", "LIMIT",
    ];
    if RESERVED.contains(&name.to_uppercase().as_str()) {
        return Err(anyhow!("Identifier '{}' cannot be a reserved word", name));
    }

    Ok(())
}

/// Reject user-declared property names that collide with internal Arrow column
/// names used by the storage layer.
///
/// Without this, declaring a property named e.g. `ext_id` produces an Arrow
/// schema with two `ext_id` fields at flush time, which Lance rejects with
/// "Duplicate field name" — silently losing all in-session writes on shutdown.
///
/// A declared property is a top-level storage column, and two characters
/// cannot appear in one:
///
/// * `.`: Lance refuses the field at table creation (it reads the name as a
///   struct path). The declaration used to succeed and accept writes, and then
///   every flush of the label failed.
/// * a backtick: Lance writes the field but cannot project it (see
///   `uni-store`'s `lance_backtick_column_probe`), so after the first flush
///   every read of the label failed with `No field named`.
///
/// An undeclared (schemaless) property of either name is unaffected: it lives
/// in the overflow column, not a field of its own.
pub fn validate_property_name(name: &str) -> Result<()> {
    if name.starts_with('_') {
        return Err(anyhow!(
            "Property name '{}' is reserved: names starting with '_' are reserved by the storage layer",
            name
        ));
    }
    if let Some(c) = name.chars().find(|c| matches!(c, '.' | '`')) {
        return Err(anyhow!(
            "Property name '{}' cannot be declared: a declared property is a storage \
             column, and a column name cannot contain '{}' (leave it undeclared to store it \
             schemalessly)",
            name,
            c
        ));
    }
    validate_reserved_property_name(name)
}

/// Property names the engine reserves for its own bookkeeping.
///
/// One definition serves both directions: a write that uses one of these
/// names (or a [`RESERVED_PROPERTY_PREFIXES`] name) is refused by
/// [`check_written_property_names`], and every read path that separates an
/// entity's user properties from its system fields hides exactly these — see
/// [`is_reserved_property_name`]. Any other name, including one that starts
/// with `_`, is a user property and reads back like any other.
///
/// Each entry is a name the engine itself gives a meaning:
///
/// * storage columns of the per-label vertex, per-type edge and main tables:
///   `overflow_json`, `_vid`, `_uid`, `_eid`, `_deleted`, `_version`,
///   `_labels`, `_created_at`, `_updated_at`;
/// * keys of the map encoding of an entity, read by `entity_ref_from_map` to
///   tell an edge from a vertex: `_type`, `_type_name`, `_src`, `_dst`,
///   `_src_vid`, `_dst_vid`, and `_all_props`, which holds a schemaless
///   entity's properties;
/// * Lance's own row columns, which a scan can project: `_rowid`, `_rowaddr`,
///   `_rowoffset`, `_row_created_at_version`, `_row_last_updated_at_version`;
/// * per-variable query columns the planner synthesizes beside an entity:
///   `_label` (external-id lookup), `_score` (vector and full-text search) and
///   `_fwd` (an undirected traversal's per-row orientation);
/// * planner markers recorded in a variable's property set:
///   `__set_struct__` and `__with_passthrough__`.
///
/// A user property of any of these names would be read with the engine's
/// meaning instead of its own: hidden, or shadowed by the system value.
///
/// The other storage column names (`ext_id`, `eid`, `src_vid`, `dst_vid`,
/// `op`, `type`, `labels`, `props_json`) are deliberately absent: a write of
/// any of them round-trips through every storage state, so rejecting them
/// would break working data. So is `_id`: a common key in imported JSON, and
/// never what identifies an entity map, so it is an ordinary user property.
pub const RESERVED_PROPERTY_NAMES: &[&str] = &[
    "overflow_json",
    "_vid",
    "_uid",
    "_eid",
    "_deleted",
    "_version",
    "_labels",
    "_created_at",
    "_updated_at",
    "_type",
    "_type_name",
    "_src",
    "_dst",
    "_src_vid",
    "_dst_vid",
    "_all_props",
    "_label",
    "_score",
    "_fwd",
    "_rowid",
    "_rowaddr",
    "_rowoffset",
    "_row_created_at_version",
    "_row_last_updated_at_version",
    "__set_struct__",
    "__with_passthrough__",
];

/// Name prefixes of system-generated properties, reserved like
/// [`RESERVED_PROPERTY_NAMES`].
///
/// `_gen_` names the columns of generated (expression-index) properties,
/// `__fde_` a MUVERA index's derived vector column, `__jfts_` a JSON
/// full-text index's derived text column, and `__alias_of__` the alias marker
/// the planner records in a variable's property set. Each is a family of
/// names created by the engine, so a prefix is the exact rule.
/// `__key_` names the key columns of a keyed scalar index (see
/// [`IndexKey`]).
pub const RESERVED_PROPERTY_PREFIXES: &[&str] =
    &["_gen_", "__fde_", "__jfts_", "__key_", "__alias_of__"];

/// Name prefixes of the columns a batch build derives from a row's other
/// properties: a JSON full-text index's text and a keyed index's key columns.
///
/// Such a column is computed whenever a row is written to its label table and
/// is never part of what the row *is*: it is not hashed into the content UID
/// and never carried in an L0 row. A path that rebuilds a row from its stored
/// columns (compaction, a SET on a flushed vertex) must skip it.
pub const DERIVED_PROPERTY_PREFIXES: &[&str] = &[JSON_FTS_COLUMN_PREFIX, INDEX_KEY_COLUMN_PREFIX];

/// Whether `name` is a derived column (see [`DERIVED_PROPERTY_PREFIXES`]).
#[must_use]
pub fn is_derived_property_name(name: &str) -> bool {
    DERIVED_PROPERTY_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

/// Whether `name` is reserved by the engine rather than a user property.
///
/// The single test every read path uses to separate an entity's user
/// properties from its system fields, and the one the write paths use to
/// refuse a property name. A leading `_` alone does not make a name reserved.
#[must_use]
pub fn is_reserved_property_name(name: &str) -> bool {
    RESERVED_PROPERTY_NAMES.contains(&name)
        || RESERVED_PROPERTY_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

/// Whether `name` is a column the engine fills from a row's other properties
/// (see [`RESERVED_PROPERTY_PREFIXES`]).
///
/// Its value belongs to the engine: a caller's write of one is refused
/// ([`check_written_property_names`]), a row read back to be written again
/// loses it ([`drop_engine_columns`]) and gets a new one, and it is not part
/// of a row's content UID.
#[must_use]
pub fn is_engine_column_name(name: &str) -> bool {
    RESERVED_PROPERTY_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

/// Drops the columns the engine fills from a row read back from storage.
///
/// For a path that reads a row to write it again: the write computes them
/// anew, and refuses a row that carries them.
///
/// # Examples
///
/// ```
/// use uni_common::{Properties, Value};
/// use uni_common::core::schema::drop_engine_columns;
///
/// let mut row = Properties::from([
///     ("email".to_owned(), Value::String("A@x".into())),
///     ("_gen_LOWER_email_1".to_owned(), Value::String("a@x".into())),
/// ]);
/// drop_engine_columns(&mut row);
/// assert_eq!(row.len(), 1);
/// ```
pub fn drop_engine_columns(row: &mut crate::Properties) {
    row.retain(|name, _| !is_engine_column_name(name));
}

/// Reject a write whose property map uses a reserved key (see
/// [`is_reserved_property_name`]).
///
/// Every reserved name is refused, whether or not the schema declares it. The
/// engine's own columns (a generated property's `_gen_*`, a MUVERA index's
/// `__fde_*`) are declared, and a caller's value for one would stand in for
/// the one the engine computes; the engine adds them after this check.
///
/// A name that only ends like an engine's column is none: `` `a._vid` `` is a
/// property like any other.
///
/// # Errors
///
/// Returns [`crate::UniError::InvalidIdentifier`] naming the first reserved key.
pub fn check_written_property_names<'a>(
    keys: impl IntoIterator<Item = &'a String>,
) -> std::result::Result<(), crate::UniError> {
    match keys.into_iter().find(|k| is_reserved_property_name(k)) {
        Some(name) => Err(crate::UniError::reserved_property_name(name)),
        None => Ok(()),
    }
}

/// How many lists and maps a declared data type may nest.
///
/// The catalog is JSON, whose parser stops at 128 levels: a type nested past
/// that saved a catalog no later open could read.
pub const MAX_TYPE_NESTING: usize = 32;

fn type_too_deep() -> crate::UniError {
    crate::UniError::InvalidArgument {
        arg: "data type".into(),
        message: format!("a data type nests at most {MAX_TYPE_NESTING} lists and maps"),
    }
}

/// Refuses the text of a data type nested past [`MAX_TYPE_NESTING`].
///
/// For the parsers of type text, which recurse per `LIST<` and `MAP<` (`list:`
/// and `map:` in Python) on the native stack.
///
/// # Errors
///
/// `UniError::InvalidArgument` for a type nested too deeply.
pub fn check_type_nesting(text: &str) -> std::result::Result<(), crate::UniError> {
    let text = text.to_ascii_lowercase();
    let nested =
        text.matches('<').count() + text.matches("list:").count() + text.matches("map:").count();
    if nested > MAX_TYPE_NESTING {
        return Err(type_too_deep());
    }
    Ok(())
}

/// The most dimensions a vector property can be declared with.
///
/// Every row of the label stores the full width, one without the vector too,
/// so the declared width is what a row costs.
pub const MAX_VECTOR_DIMENSIONS: usize = 65_536;

/// Refuses a type nested past [`MAX_TYPE_NESTING`], or one of a vector wider
/// than [`MAX_VECTOR_DIMENSIONS`].
fn validate_declared_type(data_type: &DataType) -> Result<()> {
    fn within(data_type: &DataType, levels: usize) -> Result<()> {
        let inside = || levels.checked_sub(1).ok_or_else(type_too_deep);
        match data_type {
            DataType::Vector { dimensions } | DataType::BinaryVector { dimensions }
                if *dimensions > MAX_VECTOR_DIMENSIONS =>
            {
                Err(crate::UniError::InvalidArgument {
                    arg: "dimensions".into(),
                    message: format!(
                        "a vector property has at most {MAX_VECTOR_DIMENSIONS} dimensions, \
                         got {dimensions}"
                    ),
                }
                .into())
            }
            DataType::List(inner) => within(inner, inside()?),
            DataType::Map(key, value) => {
                within(key, inside()?)?;
                within(value, inside()?)
            }
            _ => Ok(()),
        }
    }
    within(data_type, MAX_TYPE_NESTING)
}

/// Reject names that collide with storage-layer Arrow column names.
///
/// Used both by `validate_property_name` (user-facing path) and directly by
/// `add_generated_property` (system-generated `_gen_*` path) — the latter
/// needs to bypass the underscore-prefix rule but must still reject the
/// fixed-name collisions below.
fn validate_reserved_property_name(name: &str) -> Result<()> {
    // Unprefixed names that get appended alongside user properties in the
    // per-label vertex (`storage/vertex.rs`), per-edge-type edge
    // (`storage/edge.rs`), or per-edge-type delta (`storage/delta.rs`)
    // Arrow schemas — declaring one of these as a user property produces a
    // duplicate Arrow field and a Lance "Duplicate field name" error at
    // flush time. Fixed-schema-only columns (`type`, `props_json`,
    // `labels` in the main tables) are NOT listed: those tables don't
    // append user properties, so no collision can occur.
    const RESERVED_PROPS: &[&str] = &[
        "ext_id",
        "overflow_json",
        "eid",
        "src_vid",
        "dst_vid",
        "op",
        // Internal planner sentinel: a column-name marker used by
        // `mark_set_item_variables` (uni-query::query::planner) to request
        // narrow structural projection without full-schema expansion.
        // Reserved here defensively so an internal `add_generated_property`
        // path can't accidentally create a colliding user-facing column.
        // The user-facing `validate_property_name` already rejects this
        // via the underscore-prefix rule, so this is belt-and-suspenders.
        "__set_struct__",
    ];
    if RESERVED_PROPS.contains(&name) {
        return Err(anyhow!(
            "Property name '{}' is reserved by the storage layer; please choose a different name",
            name
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::{TemporalValue, Value};

    /// A catalog another writer changed since this manager read it is not
    /// overwritten: on a store with conditional writes the save fails.
    #[tokio::test]
    async fn a_save_does_not_overwrite_a_catalog_changed_by_another_writer() {
        use object_store::ObjectStoreExt;
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = ObjectStorePath::from("catalog/schema.json");
        let a = SchemaManager::load_from_store(store.clone(), &path)
            .await
            .unwrap();
        a.add_label("A").unwrap();
        a.save().await.unwrap();
        let b = SchemaManager::load_from_store(store.clone(), &path)
            .await
            .unwrap();
        b.add_label("B").unwrap();
        b.save().await.unwrap();
        // `a` still holds the catalog as it last wrote it.
        a.add_label("A2").unwrap();
        let err = a
            .save()
            .await
            .expect_err("a stale save overwrote the catalog");
        assert!(format!("{err:#}").contains("another writer"), "{err:#}");
        let on_disk = store.get(&path).await.unwrap().bytes().await.unwrap();
        let text = String::from_utf8(on_disk.to_vec()).unwrap();
        assert!(text.contains("\"B\"") && !text.contains("A2"), "{text}");
        // Successive saves by one manager keep working.
        b.add_label("B2").unwrap();
        b.save().await.unwrap();
    }

    /// Two managers that both found no catalog cannot both create it.
    #[tokio::test]
    async fn only_one_of_two_fresh_managers_creates_the_catalog() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = ObjectStorePath::from("catalog/schema.json");
        let a = SchemaManager::load_from_store(store.clone(), &path)
            .await
            .unwrap();
        let b = SchemaManager::load_from_store(store.clone(), &path)
            .await
            .unwrap();
        a.add_label("A").unwrap();
        a.save().await.unwrap();
        b.add_label("B").unwrap();
        assert!(
            b.save().await.is_err(),
            "the second creator overwrote the first"
        );
    }

    /// A property default round-trips through the catalog JSON exactly,
    /// typed values included, and a catalog written before defaults existed
    /// still loads (with none).
    /// A dropped label is declared as a new one, under its first id, and a
    /// column goes on only with its type.
    #[test]
    fn a_dropped_label_is_declared_as_a_new_one() -> Result<()> {
        let mut schema = Schema::default();
        let mut draft = SchemaDraft::new(&mut schema);
        let id = draft.add_label("A")?;
        draft.add_label("B")?;
        draft.add_property("A", "wide", DataType::String, true)?;
        draft.add_property("A", "strict", DataType::Int64, false)?;
        let target = ConstraintTarget::Label("A".to_string());
        assert!(draft.schema().left_by_dropped(&target, &[]).is_empty());

        draft.drop_label("A", false)?;
        assert!(!draft.schema().declares_label("A"));
        assert!(draft.schema().is_only_dropped("A"));
        let declared = |name: &str, data_type: DataType, nullable: bool| RedeclaredProperty {
            name: name.to_string(),
            data_type,
            nullable,
        };
        let left = |properties: &[RedeclaredProperty]| {
            let left = draft.schema().left_by_dropped(&target, properties);
            left.properties
        };
        assert_eq!(left(&[]), ["strict", "wide"]);
        let same = declared("wide", DataType::String, false);
        assert_eq!(left(std::slice::from_ref(&same)), ["strict"]);
        // The column takes no null.
        let looser = declared("strict", DataType::Int64, true);
        assert_eq!(left(&[same.clone(), looser]), ["strict"]);
        let other = declared("wide", DataType::Int64, true);
        assert_eq!(left(&[other]), ["strict", "wide"]);

        assert_eq!(draft.add_label("A")?, id);
        assert!(draft.schema().declares_label("A"));
        assert!(!draft.schema().properties.contains_key("A"));
        assert!(draft.add_label("A").is_err());
        Ok(())
    }

    #[test]
    fn property_default_round_trips_and_is_optional() {
        use crate::value::{TemporalValue, Value};
        for default in [
            Value::Int(7),
            Value::Float(2.0),
            Value::String("x".into()),
            Value::Temporal(TemporalValue::Date {
                days_since_epoch: 18_263,
            }),
            Value::List(vec![Value::String("a".into())]),
        ] {
            let meta = PropertyMeta {
                r#type: DataType::String,
                nullable: true,
                added_in: 1,
                state: SchemaElementState::Active,
                generation_expression: None,
                description: None,
                default: Some(default.clone()),
                required_for_writes: false,
            };
            let json = serde_json::to_string(&meta).unwrap();
            let back: PropertyMeta = serde_json::from_str(&json).unwrap();
            assert_eq!(back.default, Some(default));
        }
        // A catalog written before defaults: the same JSON without the key.
        let mut old: serde_json::Value = serde_json::to_value(PropertyMeta {
            r#type: DataType::String,
            nullable: true,
            added_in: 1,
            state: SchemaElementState::Active,
            generation_expression: None,
            description: None,
            default: None,
            required_for_writes: false,
        })
        .unwrap();
        assert!(old.get("default").is_none());
        old.as_object_mut().unwrap().remove("default");
        let meta: PropertyMeta = serde_json::from_value(old).unwrap();
        assert_eq!(meta.default, None);
    }

    /// `apply_property_defaults` fills only absent keys: an explicit NULL stays.
    #[test]
    fn apply_property_defaults_keeps_explicit_null() {
        use crate::value::Value;
        let mut schema = Schema::default();
        let mut props = HashMap::new();
        props.insert(
            "q".to_string(),
            PropertyMeta {
                r#type: DataType::Int64,
                nullable: true,
                added_in: 1,
                state: SchemaElementState::Active,
                generation_expression: None,
                description: None,
                default: Some(Value::Int(1)),
                required_for_writes: false,
            },
        );
        schema.properties.insert("L".to_string(), props);
        let mut absent = HashMap::new();
        assert!(schema.apply_property_defaults(["L"], &mut absent));
        assert_eq!(absent.get("q"), Some(&Value::Int(1)));
        let mut null = HashMap::from([("q".to_string(), Value::Null)]);
        assert!(!schema.apply_property_defaults(["L"], &mut null));
        assert_eq!(null.get("q"), Some(&Value::Null));
    }

    /// A dropped (tombstoned) label's defaults are not applied: the name may
    /// be reused schemalessly, and the old declaration no longer speaks for it.
    #[tokio::test]
    async fn apply_property_defaults_skips_a_dropped_label() {
        use crate::value::Value;
        let dir = tempdir().unwrap();
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let manager = SchemaManager::load_from_store(store, &ObjectStorePath::from("schema.json"))
            .await
            .unwrap();
        manager.add_label("L").unwrap();
        manager
            .add_property("L", "q", DataType::Int64, true)
            .unwrap();
        manager
            .set_property_default("L", "q", Some(Value::Int(1)))
            .unwrap();
        let mut props = HashMap::new();
        assert!(manager.schema().apply_property_defaults(["L"], &mut props));
        manager.drop_label("L", false).unwrap();
        let mut props = HashMap::new();
        let schema = manager.schema();
        assert!(!schema.has_property_defaults(["L"]));
        assert!(!schema.apply_property_defaults(["L"], &mut props));
        assert!(props.is_empty(), "{props:?}");
    }

    /// A declaration types a property only on the labels in scope. `F` and
    /// `G` declare `v` as `Float64`, `H` as `Int64`; `S` declares nothing.
    #[test]
    fn scoped_property_meta_reads_only_the_labels_in_scope() {
        let meta = |t: DataType| PropertyMeta {
            r#type: t,
            nullable: true,
            added_in: 1,
            state: SchemaElementState::Active,
            generation_expression: None,
            description: None,
            default: None,
            required_for_writes: false,
        };
        let mut schema = Schema::default();
        for (label, t) in [
            ("F", DataType::Float64),
            ("G", DataType::Float64),
            ("H", DataType::Int64),
        ] {
            schema
                .properties
                .insert(label.into(), HashMap::from([("v".to_string(), meta(t))]));
        }
        let ty = |scope: EntityScope<'_, &str>| {
            schema
                .scoped_property_meta(scope, "v")
                .map(|m| m.r#type.clone())
        };
        let float = Some(DataType::Float64);
        // The schemaless label borrows nothing from `F`.
        assert_eq!(ty(EntityScope::AllOf(&["S"])), None);
        assert_eq!(ty(EntityScope::AllOf(&[])), None);
        // A vertex carrying `S` and `F` is written under `F`'s declaration.
        assert_eq!(ty(EntityScope::AllOf(&["S", "F"])), float);
        assert_eq!(ty(EntityScope::AllOf(&["F", "G"])), float);
        assert_eq!(ty(EntityScope::AllOf(&["F", "H"])), None);
        // One of several: every alternative must declare it alike.
        assert_eq!(ty(EntityScope::OneOf(&["F", "G"])), float);
        assert_eq!(ty(EntityScope::OneOf(&["F", "S"])), None);
        assert_eq!(ty(EntityScope::OneOf(&["S", "F"])), None);
        assert_eq!(ty(EntityScope::OneOf(&["F", "H"])), None);
        assert_eq!(ty(EntityScope::OneOf(&[])), None);
    }

    /// The two variants a downstream catch-all was silently swallowing, plus
    /// the nested forms, so a future tidy-up cannot change a Python-visible
    /// string without failing here.
    #[test]
    fn repr_names_cover_the_variants_a_catch_all_used_to_hide() {
        assert_eq!(
            DataType::BinaryVector { dimensions: 64 }.repr_name(),
            "binary_vector(64)",
            "BinaryVector had no arm at all while this match lived downstream \
             of a #[non_exhaustive] enum, and fell to its UNKNOWN catch-all"
        );
        assert_eq!(
            DataType::SparseVector { dimensions: 30000 }.repr_name(),
            "sparse_vector(30000)"
        );
        assert_eq!(DataType::Vector { dimensions: 8 }.repr_name(), "vector(8)");
        assert_eq!(DataType::CypherValue.repr_name(), "JSON");

        // Nested forms embed the `DataType.` / `CrdtType.` prefix the Python
        // `__repr__` adds, because they used to be built by recursing through
        // the pyclass wrapper.
        assert_eq!(
            DataType::List(Box::new(DataType::String)).repr_name(),
            "list(DataType.STRING)"
        );
        assert_eq!(
            DataType::Map(Box::new(DataType::String), Box::new(DataType::Int64)).repr_name(),
            "map(DataType.STRING, DataType.INT64)"
        );
        assert_eq!(
            DataType::Crdt(CrdtType::GCounter).repr_name(),
            "crdt(CrdtType.G_COUNTER)"
        );

        // `repr_name` and `type_name` are different Python-visible spellings of
        // the same variant and must not be collapsed into one another.
        assert_eq!(CrdtType::GCounter.repr_name(), "G_COUNTER");
        assert_eq!(CrdtType::GCounter.type_name(), "GCounter");
    }
    use object_store::local::LocalFileSystem;
    use tempfile::tempdir;

    #[test]
    fn binary_vector_metrics_exact() {
        // Hamming = number of differing bits. 0x00 vs 0xFF = 8 bits; 0xA5 vs 0xA5
        // = 0; 0x0F vs 0x00 = 4 bits.
        assert_eq!(
            DistanceMetric::Hamming.compute_distance_binary(&[0x00], &[0xFF]),
            8.0
        );
        assert_eq!(
            DistanceMetric::Hamming.compute_distance_binary(&[0xA5, 0x0F], &[0xA5, 0x00]),
            4.0
        );
        assert_eq!(
            DistanceMetric::Hamming.compute_distance_binary(&[0xA5], &[0xA5]),
            0.0
        );

        // Jaccard = 1 − |A∩B|/|A∪B|. 0b1100 & 0b1010 = 0b1000 (1 bit);
        // 0b1100 | 0b1010 = 0b1110 (3 bits) → 1 − 1/3 = 2/3.
        let j = DistanceMetric::Jaccard.compute_distance_binary(&[0b1100], &[0b1010]);
        assert!((j - (2.0 / 3.0)).abs() < 1e-6, "got {j}");
        // Identical vectors → distance 0.
        assert_eq!(
            DistanceMetric::Jaccard.compute_distance_binary(&[0xFF], &[0xFF]),
            0.0
        );
        // Two all-zero vectors are defined as distance 0 (empty union).
        assert_eq!(
            DistanceMetric::Jaccard.compute_distance_binary(&[0x00, 0x00], &[0x00, 0x00]),
            0.0
        );
    }

    #[test]
    fn binary_metrics_are_binary_and_route_correctly() {
        assert!(DistanceMetric::Hamming.is_binary());
        assert!(DistanceMetric::Jaccard.is_binary());
        assert!(!DistanceMetric::L2.is_binary());
        assert!(!DistanceMetric::L1.is_binary());
    }

    #[test]
    #[should_panic(expected = "binary-vector metric")]
    fn float_compute_distance_rejects_binary_metric() {
        DistanceMetric::Hamming.compute_distance(&[1.0], &[0.0]);
    }

    #[test]
    fn check_binary_vector_value_guards() {
        let ty = DataType::BinaryVector { dimensions: 3 };
        assert!(
            ty.check_vector_dims(&Value::BinaryVector(vec![1, 2, 3]))
                .is_ok()
        );
        assert!(ty.check_vector_dims(&Value::Null).is_ok());
        // Wrong lane count.
        assert!(
            ty.check_vector_dims(&Value::BinaryVector(vec![1, 2]))
                .is_err()
        );
        // List of byte-ints is the literal form.
        assert!(
            ty.check_vector_dims(&Value::List(vec![
                Value::Int(0),
                Value::Int(255),
                Value::Int(128)
            ]))
            .is_ok()
        );
        // Out-of-byte-range element.
        assert!(
            ty.check_vector_dims(&Value::List(vec![
                Value::Int(0),
                Value::Int(256),
                Value::Int(1)
            ]))
            .is_err()
        );
    }

    #[test]
    fn test_datatype_accepts_matrix() {
        let dt = || TemporalValue::DateTime {
            nanos_since_epoch: 0,
            offset_seconds: 0,
            timezone_name: None,
        };

        // Null is accepted by every type (nullability checked separately).
        for ty in [
            DataType::String,
            DataType::Int64,
            DataType::Bool,
            DataType::DateTime,
            DataType::Float64,
        ] {
            assert!(ty.accepts(&Value::Null), "{ty:?} must accept Null");
        }

        // Exact-type matches.
        assert!(DataType::String.accepts(&Value::String("x".into())));
        assert!(DataType::Int64.accepts(&Value::Int(1)));
        assert!(DataType::Bool.accepts(&Value::Bool(true)));
        assert!(DataType::DateTime.accepts(&Value::Temporal(dt())));

        // Intentional lossless widenings remain allowed.
        assert!(
            DataType::Float64.accepts(&Value::Int(3)),
            "Int widens to Float"
        );
        assert!(DataType::Int32.accepts(&Value::Int(3)), "Int fits Int32");
        assert!(DataType::Timestamp.accepts(&Value::Temporal(dt())));
        assert!(
            DataType::Timestamp.accepts(&Value::String("2026-01-01T00:00:00Z".into())),
            "storage parses strings for non-struct Timestamp columns"
        );

        // The #68 data-loss cases must be rejected (coercion handles strings separately).
        assert!(
            !DataType::DateTime.accepts(&Value::String("2026-01-01T00:00:00Z".into())),
            "String into a DateTime struct column nulls silently — reject here"
        );
        assert!(!DataType::Bool.accepts(&Value::Int(1)));
        assert!(!DataType::Int64.accepts(&Value::Bool(true)));
        assert!(!DataType::Int64.accepts(&Value::Float(1.5)));
        assert!(
            !DataType::String.accepts(&Value::Int(10)),
            "no implicit stringification"
        );
        assert!(!DataType::Duration.accepts(&Value::String("P1D".into())));
        for temporal in [DataType::Date, DataType::Time, DataType::DateTime] {
            assert!(!temporal.accepts(&Value::Int(2020)), "{temporal:?}");
        }
        assert!(
            DataType::Timestamp.accepts(&Value::Int(2020)),
            "nanoseconds since 1970 are the storage form of a Timestamp"
        );

        // Opaque columns accept anything.
        assert!(DataType::CypherValue.accepts(&Value::Map(Default::default())));
    }

    #[test]
    fn test_check_vector_dims_matrix() {
        let vec3 = DataType::Vector { dimensions: 3 };
        let multi2 = DataType::List(Box::new(DataType::Vector { dimensions: 2 }));
        let flist = |vals: &[f64]| Value::List(vals.iter().map(|f| Value::Float(*f)).collect());

        // Null is accepted everywhere (nullability enforced separately).
        assert!(vec3.check_vector_dims(&Value::Null).is_ok());
        assert!(multi2.check_vector_dims(&Value::Null).is_ok());

        // Correct-dimension values pass; Int elements are numeric.
        assert!(
            vec3.check_vector_dims(&Value::Vector(vec![1.0, 2.0, 3.0]))
                .is_ok()
        );
        assert!(vec3.check_vector_dims(&flist(&[1.0, 2.0, 3.0])).is_ok());
        assert!(
            vec3.check_vector_dims(&Value::List(vec![
                Value::Int(1),
                Value::Float(2.0),
                Value::Int(3)
            ]))
            .is_ok()
        );

        // The #137 cases: wrong length, empty list, non-numeric element, wrong shape.
        assert_eq!(
            vec3.check_vector_dims(&Value::Vector(vec![1.0, 2.0])),
            Err(VectorDimError::WrongLength {
                expected: 3,
                actual: 2
            })
        );
        assert_eq!(
            vec3.check_vector_dims(&flist(&[1.0, 2.0, 3.0, 4.0, 5.0])),
            Err(VectorDimError::WrongLength {
                expected: 3,
                actual: 5
            })
        );
        assert_eq!(
            vec3.check_vector_dims(&Value::List(vec![])),
            Err(VectorDimError::WrongLength {
                expected: 3,
                actual: 0
            })
        );
        assert_eq!(
            vec3.check_vector_dims(&Value::List(vec![
                Value::Float(1.0),
                Value::String("x".into()),
                Value::Float(3.0),
            ])),
            Err(VectorDimError::NonNumericElement { index: 1 })
        );
        assert_eq!(
            vec3.check_vector_dims(&Value::List(vec![
                Value::Float(1.0),
                Value::Null,
                Value::Float(3.0)
            ])),
            Err(VectorDimError::NonNumericElement { index: 1 })
        );
        assert_eq!(
            vec3.check_vector_dims(&Value::String("not a vector".into())),
            Err(VectorDimError::NotAVector { actual: "String" })
        );

        // Multi-vector: empty token list is a legal empty multi-vector; each
        // token must match the declared per-token dimensions.
        assert!(multi2.check_vector_dims(&Value::List(vec![])).is_ok());
        assert!(
            multi2
                .check_vector_dims(&Value::List(vec![flist(&[1.0, 2.0]), flist(&[3.0, 4.0])]))
                .is_ok()
        );
        assert_eq!(
            multi2.check_vector_dims(&Value::List(vec![
                flist(&[1.0, 2.0]),
                flist(&[9.0, 9.0, 9.0])
            ])),
            Err(VectorDimError::TokenWrongLength {
                token: 1,
                expected: 2,
                actual: 3
            })
        );
        assert_eq!(
            multi2.check_vector_dims(&Value::List(vec![Value::String("tok".into())])),
            Err(VectorDimError::TokenNotAVector {
                token: 0,
                actual: "String"
            })
        );
        assert_eq!(
            multi2.check_vector_dims(&Value::Vector(vec![1.0, 2.0])),
            Err(VectorDimError::NotATokenList { actual: "Vector" })
        );

        // Non-vector declared types never object, so callers may check unconditionally.
        assert!(
            DataType::Int64
                .check_vector_dims(&Value::String("x".into()))
                .is_ok()
        );
        assert!(
            DataType::List(Box::new(DataType::Float64))
                .check_vector_dims(&Value::List(vec![Value::String("x".into())]))
                .is_ok()
        );
        assert!(
            DataType::SparseVector { dimensions: 8 }
                .check_vector_dims(&Value::Map(Default::default()))
                .is_ok()
        );

        // Error rendering carries both lengths so write errors are actionable.
        let msg = VectorDimError::WrongLength {
            expected: 4,
            actual: 5,
        }
        .to_string();
        assert!(msg.contains('4') && msg.contains('5'), "message: {msg}");
    }

    #[tokio::test]
    async fn test_declare_property_idempotent_and_conflicting() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = ObjectStorePath::from("schema.json");
        let manager = SchemaManager::load_from_store(store.clone(), &path).await?;

        manager.add_label("Doc")?;
        let vec4 = DataType::Vector { dimensions: 4 };

        // First declaration inserts.
        assert!(manager.declare_property("Doc", "embedding", vec4.clone(), true, None)?);

        // Identical re-declaration is an idempotent no-op — the register-on-every-open
        // pattern; a differing description is docs-only and also ignored.
        assert!(!manager.declare_property("Doc", "embedding", vec4.clone(), true, None)?);
        assert!(!manager.declare_property(
            "Doc",
            "embedding",
            vec4.clone(),
            true,
            Some("new docs".into())
        )?);

        // A dimension change is a conflict (#137 case c), and the message must not
        // contain "already exists" (historically string-matched and swallowed).
        let err = manager
            .declare_property(
                "Doc",
                "embedding",
                DataType::Vector { dimensions: 8 },
                true,
                None,
            )
            .unwrap_err()
            .to_string();
        assert!(err.contains('4') && err.contains('8'), "message: {err}");
        assert!(!err.contains("already exists"), "message: {err}");

        // Nullability flips are conflicts too — they change NOT NULL enforcement.
        assert!(
            manager
                .declare_property("Doc", "embedding", vec4.clone(), false, None)
                .is_err()
        );

        // The schema still holds the original declaration.
        let schema = manager.schema();
        let meta = &schema.properties["Doc"]["embedding"];
        assert_eq!(meta.r#type, vec4);
        assert!(meta.nullable);
        Ok(())
    }

    #[test]
    fn a_written_name_the_engine_reserves_is_refused() {
        let check = |name: &str| check_written_property_names([&name.to_owned()]);
        for name in ["_vid", "_gen_LOWER_a_1", "__fde_i", "__jfts_a", "__key_a"] {
            assert!(
                matches!(check(name), Err(crate::UniError::InvalidIdentifier { name: n, .. }) if n == name),
                "{name}"
            );
        }
        for name in ["name", "_id", "ext_id", "a._gen_b", "_genre", "__fd"] {
            assert!(check(name).is_ok(), "{name}");
        }
    }

    #[tokio::test]
    async fn test_schema_management() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = ObjectStorePath::from("schema.json");
        let manager = SchemaManager::load_from_store(store.clone(), &path).await?;

        // Labels
        let lid = manager.add_label("Person")?;
        assert_eq!(lid, 1);
        assert!(manager.add_label("Person").is_err());

        // Properties
        manager.add_property("Person", "name", DataType::String, false)?;
        assert!(
            manager
                .add_property("Person", "name", DataType::String, false)
                .is_err()
        );

        // Edge types
        let tid = manager.add_edge_type("knows", vec!["Person".into()], vec!["Person".into()])?;
        assert_eq!(tid, 1);

        manager.save().await?;
        // Check file exists
        assert!(store.get(&path).await.is_ok());

        let manager2 = SchemaManager::load_from_store(store, &path).await?;
        assert!(manager2.schema().labels.contains_key("Person"));
        assert!(
            manager2
                .schema()
                .properties
                .get("Person")
                .unwrap()
                .contains_key("name")
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_reserved_property_names_rejected() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = ObjectStorePath::from("schema.json");
        let manager = SchemaManager::load_from_store(store, &path).await?;

        manager.add_label("Tiny")?;

        // Unprefixed reserved names — these collide with internal Arrow
        // columns in storage tables and previously caused Lance
        // "Duplicate field name" errors at flush time.
        for reserved in &["ext_id", "overflow_json", "eid", "src_vid", "dst_vid", "op"] {
            let err = manager
                .add_property("Tiny", reserved, DataType::String, true)
                .expect_err(&format!("expected '{reserved}' to be rejected"));
            assert!(
                err.to_string().contains("reserved"),
                "error for '{reserved}' should mention 'reserved', got: {err}"
            );
        }

        // Planner sentinel — reserved in RESERVED_PROPS (belt-and-suspenders
        // alongside the underscore-prefix rule). Confirms an internal
        // `add_generated_property` path cannot accidentally create a column
        // that collides with the SET-target structural-projection marker.
        let err = manager
            .add_property("Tiny", "__set_struct__", DataType::String, true)
            .expect_err("expected '__set_struct__' to be rejected");
        assert!(
            err.to_string().contains("reserved"),
            "__set_struct__ rejection should mention 'reserved', got: {err}"
        );

        // Leading-underscore pattern rule.
        for reserved in &["_vid", "_uid", "_eid", "_version", "_created_at"] {
            assert!(
                manager
                    .add_property("Tiny", reserved, DataType::String, true)
                    .is_err(),
                "expected '{reserved}' to be rejected"
            );
        }

        // Names that merely contain a reserved substring should still be
        // accepted.
        manager.add_property("Tiny", "ext_id_foo", DataType::String, true)?;
        manager.add_property("Tiny", "user_op", DataType::String, true)?;
        manager.add_property("Tiny", "type_name", DataType::String, true)?;

        // Same check applies to edge-type properties (single dispatch).
        manager.add_edge_type("knows", vec!["Tiny".into()], vec!["Tiny".into()])?;
        assert!(
            manager
                .add_property("knows", "src_vid", DataType::Int64, true)
                .is_err()
        );

        // And to generated properties.
        assert!(
            manager
                .add_generated_property(
                    "Tiny",
                    "ext_id",
                    DataType::String,
                    "concat('x', name)".into()
                )
                .is_err()
        );

        Ok(())
    }

    #[test]
    fn test_normalize_function_names() {
        assert_eq!(
            SchemaManager::normalize_function_names("lower(email)"),
            "LOWER(email)"
        );
        assert_eq!(
            SchemaManager::normalize_function_names("LOWER(email)"),
            "LOWER(email)"
        );
        assert_eq!(
            SchemaManager::normalize_function_names("Lower(email)"),
            "LOWER(email)"
        );
        assert_eq!(
            SchemaManager::normalize_function_names("trim(lower(email))"),
            "TRIM(LOWER(email))"
        );
    }

    #[test]
    fn test_generated_column_name_case_insensitive() {
        let col1 = SchemaManager::generated_column_name("lower(email)");
        let col2 = SchemaManager::generated_column_name("LOWER(email)");
        let col3 = SchemaManager::generated_column_name("Lower(email)");
        assert_eq!(col1, col2);
        assert_eq!(col2, col3);
        assert!(col1.starts_with("_gen_LOWER_email_"));
    }

    #[test]
    fn quoted_text_of_an_index_expression_keeps_its_case() {
        let column = SchemaManager::generated_column_name;
        for (one, other) in [
            ("replace(s, 'a(', '')", "replace(s, 'A(', '')"),
            ("replace(s, '\\'a(', '')", "replace(s, '\\'A(', '')"),
            ("lower(`a(b`)", "lower(`A(b`)"),
        ] {
            assert_ne!(column(one), column(other));
        }
        assert_eq!(
            column("replace(s, 'x', lower(t))"),
            column("REPLACE(s, 'x', LOWER(t))")
        );
    }

    #[test]
    fn test_index_metadata_serde_backward_compat() {
        // Simulate old JSON without metadata field
        let json = r#"{
            "type": "Scalar",
            "name": "idx_person_name",
            "label": "Person",
            "properties": ["name"],
            "index_type": "BTree",
            "where_clause": null
        }"#;
        let def: IndexDefinition = serde_json::from_str(json).unwrap();
        let meta = def.metadata();
        assert_eq!(meta.status, IndexStatus::Online);
        assert!(meta.last_built_at.is_none());
        assert!(meta.row_count_at_build.is_none());
    }

    #[test]
    fn test_index_metadata_serde_roundtrip() {
        let now = Utc::now();
        let def = IndexDefinition::Scalar(ScalarIndexConfig {
            name: "idx_test".to_string(),
            label: "Test".to_string(),
            properties: vec!["prop".to_string()],
            index_type: ScalarIndexType::BTree,
            where_clause: None,
            metadata: IndexMetadata {
                status: IndexStatus::Building,
                last_built_at: Some(now),
                row_count_at_build: Some(42),
                analysis_revision: FTS_ANALYSIS_REVISION,
            },
            key: None,
        });

        let json = serde_json::to_string(&def).unwrap();
        let parsed: IndexDefinition = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.metadata().status, IndexStatus::Building);
        assert_eq!(parsed.metadata().row_count_at_build, Some(42));
        assert!(parsed.metadata().last_built_at.is_some());
    }

    #[tokio::test]
    async fn test_update_index_metadata() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = ObjectStorePath::from("schema.json");
        let manager = SchemaManager::load_from_store(store, &path).await?;

        manager.add_label("Person")?;
        let idx = IndexDefinition::Scalar(ScalarIndexConfig {
            name: "idx_test".to_string(),
            label: "Person".to_string(),
            properties: vec!["name".to_string()],
            index_type: ScalarIndexType::BTree,
            where_clause: None,
            metadata: Default::default(),
            key: None,
        });
        manager.add_index(idx)?;

        // Verify initial status is Online
        let initial = manager.get_index("idx_test").unwrap();
        assert_eq!(initial.metadata().status, IndexStatus::Online);

        // Update to Building
        manager.update_index_metadata("idx_test", |m| {
            m.status = IndexStatus::Building;
            m.row_count_at_build = Some(100);
        })?;

        let updated = manager.get_index("idx_test").unwrap();
        assert_eq!(updated.metadata().status, IndexStatus::Building);
        assert_eq!(updated.metadata().row_count_at_build, Some(100));

        // Non-existent index should error
        assert!(manager.update_index_metadata("nope", |_| {}).is_err());

        Ok(())
    }

    /// `add_internal_property` reports whether THIS call inserted the property: `true` on
    /// first insert, `false` on idempotent re-registration, `Err` on a type conflict. The
    /// MUVERA backfill gates on this (only the inserter backfills), so two concurrent
    /// creates of the same index can't both run the full-table rewrite (issue #107).
    #[tokio::test]
    async fn add_internal_property_reports_newly_added() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = ObjectStorePath::from("schema.json");
        let manager = SchemaManager::load_from_store(store, &path).await?;
        manager.add_label("Doc")?;

        let dt = DataType::Vector { dimensions: 16 };
        // First registration: newly added.
        assert!(manager.add_internal_property("Doc", "__fde_x", dt.clone(), true)?);
        // Idempotent re-registration with the same type: NOT newly added.
        assert!(!manager.add_internal_property("Doc", "__fde_x", dt.clone(), true)?);
        // Same name, conflicting type: hard error (no silent divergence).
        assert!(
            manager
                .add_internal_property("Doc", "__fde_x", DataType::Vector { dimensions: 8 }, true)
                .is_err()
        );
        Ok(())
    }

    /// `add_index` is upsert-by-name (issue rustic-ai/uni-db#63). Repeat
    /// invocations with the same `IndexDefinition::name()` must replace
    /// the entry in place rather than appending. Subsequent `add_index`
    /// calls also reflect metadata updates from the new definition.
    #[tokio::test]
    async fn test_add_index_is_upsert_by_name() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = ObjectStorePath::from("schema.json");
        let manager = SchemaManager::load_from_store(store, &path).await?;
        manager.add_label("Person")?;

        let initial = IndexDefinition::Scalar(ScalarIndexConfig {
            name: "idx_test".to_string(),
            label: "Person".to_string(),
            properties: vec!["name".to_string()],
            index_type: ScalarIndexType::BTree,
            where_clause: None,
            metadata: IndexMetadata {
                status: IndexStatus::Building,
                ..Default::default()
            },
            key: None,
        });
        manager.add_index(initial.clone())?;
        assert_eq!(manager.schema().indexes.len(), 1);

        // Re-add the identical def — must remain a single entry.
        manager.add_index(initial.clone())?;
        assert_eq!(
            manager.schema().indexes.len(),
            1,
            "duplicate add_index by name must not append"
        );

        // Re-add with updated metadata — must replace in place, len unchanged.
        let mut updated_cfg = match initial {
            IndexDefinition::Scalar(c) => c,
            _ => unreachable!(),
        };
        updated_cfg.metadata.status = IndexStatus::Online;
        updated_cfg.metadata.row_count_at_build = Some(42);
        manager.add_index(IndexDefinition::Scalar(updated_cfg))?;
        assert_eq!(manager.schema().indexes.len(), 1);
        let stored = manager.get_index("idx_test").unwrap();
        assert_eq!(stored.metadata().status, IndexStatus::Online);
        assert_eq!(stored.metadata().row_count_at_build, Some(42));

        // A *different* name appends as a new entry.
        let other = IndexDefinition::Scalar(ScalarIndexConfig {
            name: "idx_other".to_string(),
            label: "Person".to_string(),
            properties: vec!["age".to_string()],
            index_type: ScalarIndexType::BTree,
            where_clause: None,
            metadata: IndexMetadata::default(),
            key: None,
        });
        manager.add_index(other)?;
        assert_eq!(manager.schema().indexes.len(), 2);

        Ok(())
    }

    /// `load_from_store` self-heals catalogs that were bloated by the
    /// pre-fix `add_index` (kept the *last* def per name).
    #[tokio::test]
    async fn test_load_dedups_bloated_indexes() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = ObjectStorePath::from("schema.json");

        // Seed disk with a hand-crafted bloated schema: 50 entries, all
        // sharing the same name. The last entry has distinct metadata so
        // we can assert "last writer wins" semantics.
        let mut schema = Schema::default();
        schema.labels.insert(
            "Person".to_string(),
            LabelMeta {
                id: 1,
                created_at: chrono::Utc::now(),
                state: SchemaElementState::Active,
                description: None,
            },
        );
        let make = |status: IndexStatus, count: Option<u64>| {
            IndexDefinition::Scalar(ScalarIndexConfig {
                name: "idx_dup".to_string(),
                label: "Person".to_string(),
                properties: vec!["name".to_string()],
                index_type: ScalarIndexType::BTree,
                where_clause: None,
                metadata: IndexMetadata {
                    status,
                    row_count_at_build: count,
                    ..Default::default()
                },
                key: None,
            })
        };
        for _ in 0..49 {
            schema.indexes.push(make(IndexStatus::Building, None));
        }
        schema.indexes.push(make(IndexStatus::Online, Some(123)));
        let json = serde_json::to_string_pretty(&schema)?;
        store.put(&path, json.into()).await?;

        let manager = SchemaManager::load_from_store(store, &path).await?;
        let schema = manager.schema();
        assert_eq!(
            schema.indexes.len(),
            1,
            "load() must collapse 50 duplicates by name to 1"
        );
        // Last-writer-wins: the kept entry is the final push (Online, 123).
        assert_eq!(schema.indexes[0].metadata().status, IndexStatus::Online);
        assert_eq!(schema.indexes[0].metadata().row_count_at_build, Some(123));

        Ok(())
    }

    /// A declaration is found in every state, an `Online` one first; only an
    /// `Online` one is found where the artifact is read.
    #[test]
    fn a_declared_index_is_found_in_every_state() {
        let vector = |name: &str, metric: DistanceMetric, status: IndexStatus| {
            IndexDefinition::Vector(VectorIndexConfig {
                name: name.to_string(),
                label: "Document".to_string(),
                property: "embedding".to_string(),
                index_type: VectorIndexType::Flat,
                metric,
                embedding_config: None,
                metadata: IndexMetadata {
                    status,
                    ..Default::default()
                },
                default_refine_factor: None,
            })
        };
        let sparse = |status: IndexStatus| {
            IndexDefinition::Sparse(SparseVectorIndexConfig {
                name: "sparse".to_string(),
                label: "Document".to_string(),
                property: "terms".to_string(),
                dimensions: 100,
                quantize: true,
                embedding_config: None,
                idf_modifier: true,
                metadata: IndexMetadata {
                    status,
                    ..Default::default()
                },
            })
        };
        for status in [
            IndexStatus::Online,
            IndexStatus::Building,
            IndexStatus::Stale,
            IndexStatus::Failed,
        ] {
            let mut schema = Schema::default();
            schema
                .indexes
                .push(vector("cosine", DistanceMetric::Cosine, status.clone()));
            schema.indexes.push(sparse(status.clone()));

            let declared = schema.declared_vector_index("Document", "embedding");
            assert_eq!(
                declared.map(|config| config.metric.clone()),
                Some(DistanceMetric::Cosine),
                "{status:?}"
            );
            assert!(
                schema
                    .declared_sparse_index("Document", "terms")
                    .is_some_and(|config| config.idf_modifier),
                "{status:?}"
            );
            assert_eq!(
                schema
                    .online_vector_index("Document", "embedding")
                    .is_some(),
                status == IndexStatus::Online,
                "{status:?}"
            );

            // An `Online` index declared later comes before one that is not.
            schema
                .indexes
                .push(vector("dot", DistanceMetric::Dot, IndexStatus::Online));
            let first = if status == IndexStatus::Online {
                "cosine"
            } else {
                "dot"
            };
            for found in [
                schema.declared_vector_index("Document", "embedding"),
                schema.online_vector_index("Document", "embedding"),
            ] {
                assert_eq!(
                    found.map(|config| config.name.as_str()),
                    Some(first),
                    "{status:?}"
                );
            }

            assert!(schema.declared_vector_index("Document", "other").is_none());
            assert!(schema.declared_vector_index("Other", "embedding").is_none());
        }
    }

    /// A snapshot is read with its own catalog once a property it has is not
    /// declared like that any more, or a name is declared that it may have
    /// undeclared rows or values of, and with the live one otherwise.
    #[test]
    fn an_earlier_snapshot_is_read_with_the_names_it_has() {
        let mut then = Schema::default();
        let mut draft = SchemaDraft::new(&mut then);
        draft.add_label("Doc").unwrap();
        draft
            .add_property("Doc", "a", DataType::String, true)
            .unwrap();
        let after = |change: &dyn Fn(&mut SchemaDraft<'_>) -> Result<()>| {
            dry_run_draft(&then, change).unwrap()
        };
        let added = after(&|draft| draft.add_property("Doc", "b", DataType::Int64, true));
        let read = added.as_of(&then).expect("without what is declared since");
        assert!(!read.properties["Doc"].contains_key("b"));
        assert_eq!(read.properties["Doc"]["a"].r#type, DataType::String);
        let labeled = after(&|draft| draft.add_label("Later").map(|_| ()));
        let read = labeled
            .as_of(&then)
            .expect("without what is declared since");
        assert!(!read.declares_label("Later"));
        assert!(then.as_of(&then).is_none());
        for changed in [
            after(&|draft| draft.rename_property("Doc", "a", "c")),
            after(&|draft| draft.drop_property("Doc", "a")),
            after(&|draft| {
                draft.drop_property("Doc", "a")?;
                draft.add_property("Doc", "a", DataType::Int64, true)
            }),
        ] {
            let read = changed.as_of(&then).expect("the names of the snapshot");
            assert_eq!(read.properties["Doc"]["a"].r#type, DataType::String);
            assert!(!read.properties["Doc"].contains_key("c"));
        }
    }

    /// Everything that names a property is found, and nothing else: not what
    /// another label has of the same name, nor a longer name around it.
    #[test]
    fn the_users_of_a_property_are_found_by_name() {
        let scalar = |name: &str, label: &str, property: &str, filter: Option<&str>| {
            IndexDefinition::Scalar(ScalarIndexConfig {
                name: name.to_string(),
                label: label.to_string(),
                properties: vec![property.to_string()],
                index_type: ScalarIndexType::BTree,
                where_clause: filter.map(str::to_string),
                metadata: IndexMetadata::default(),
                key: None,
            })
        };
        let constraint = |name: &str, constraint_type| Constraint {
            name: name.to_string(),
            constraint_type,
            target: ConstraintTarget::Label("Doc".to_string()),
            enabled: true,
        };
        let indexes = vec![
            scalar("on_a", "Doc", "a", None),
            scalar("on_ab", "Doc", "ab", None),
            scalar("partial", "Doc", "b", Some("n.a > 3")),
            scalar("elsewhere", "Other", "a", None),
        ];
        let constraints = vec![
            constraint(
                "check_a",
                ConstraintType::Check {
                    expression: "n.a > 0".to_string(),
                },
            ),
            constraint(
                "key",
                ConstraintType::NodeKey {
                    properties: vec!["b".to_string(), "a".to_string()],
                },
            ),
            constraint(
                "exists_b",
                ConstraintType::Exists {
                    property: "b".to_string(),
                },
            ),
        ];
        let mut schema = Schema {
            indexes,
            constraints,
            ..Schema::default()
        };
        let mut draft = SchemaDraft::new(&mut schema);
        draft.add_label("Doc").expect("a label");
        draft
            .add_generated_property("Doc", "_gen_a", DataType::String, "lower(a)".to_string())
            .expect("a generated column");
        assert_eq!(
            schema.users_of_property("Doc", "a"),
            [
                "index 'on_a'",
                "index 'partial'",
                "constraint 'check_a'",
                "constraint 'key'",
                "generated column '_gen_a' (lower(a))",
            ]
        );
        assert_eq!(schema.users_of_property("Doc", "ab"), ["index 'on_ab'"]);
        assert!(schema.users_of_property("Doc", "c").is_empty());
    }

    #[tokio::test]
    async fn with_overlay_empty_clones_primary_in_isolation() -> Result<()> {
        use crate::core::fork::SchemaDelta;

        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = ObjectStorePath::from("schema.json");
        let primary = SchemaManager::load_from_store(store, &path).await?;
        primary.add_label("Person")?;

        let overlay = primary.with_overlay(&SchemaDelta::empty());
        assert_eq!(overlay.schema().labels.len(), 1);

        // Phase 1 invariant: mutating the overlay manager must not bleed
        // into primary's schema.
        overlay.add_label("Forked")?;
        assert!(overlay.schema().labels.contains_key("Forked"));
        assert!(!primary.schema().labels.contains_key("Forked"));

        Ok(())
    }

    #[tokio::test]
    async fn with_overlay_merges_added_labels_and_edge_types() -> Result<()> {
        use crate::core::fork::SchemaDelta;
        use chrono::Utc;

        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = ObjectStorePath::from("schema.json");
        let primary = SchemaManager::load_from_store(store, &path).await?;
        primary.add_label("Existing")?;

        let label_meta = LabelMeta {
            id: 99,
            created_at: Utc::now(),
            state: SchemaElementState::Active,
            description: None,
        };
        let edge_meta = EdgeTypeMeta {
            id: 99,
            src_labels: vec!["NewLabel".into()],
            dst_labels: vec!["NewLabel".into()],
            state: SchemaElementState::Active,
            description: None,
            endpoint_conformance: Default::default(),
        };
        let delta = SchemaDelta {
            added_labels: vec![("NewLabel".to_string(), label_meta)],
            added_edge_types: vec![("NewEdge".to_string(), edge_meta)],
            added_properties: vec![],
            added_schemaless_edge_types: vec![],
        };

        let overlay = primary.with_overlay(&delta);
        let merged = overlay.schema();
        assert!(merged.labels.contains_key("Existing"));
        assert!(merged.labels.contains_key("NewLabel"));
        assert!(merged.edge_types.contains_key("NewEdge"));

        // Primary unchanged.
        assert!(!primary.schema().labels.contains_key("NewLabel"));
        Ok(())
    }

    /// Schemaless edge-type names recorded in an overlay are interned in the
    /// merged registry by name. A name primary already knows keeps primary's
    /// id; a fork-only name gets a fresh id, never one primary already gave
    /// to a different name.
    #[tokio::test]
    async fn with_overlay_interns_schemaless_edge_type_names() -> Result<()> {
        use crate::core::fork::SchemaDelta;

        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = ObjectStorePath::from("schema.json");
        let primary = SchemaManager::load_from_store(store, &path).await?;
        // Primary's types with committed edges; a provisional name (a running
        // transaction's) is carried with its id but not listed.
        let shared = primary.get_or_assign_committed_edge_type_id("SHARED");
        let foo = primary.get_or_assign_committed_edge_type_id("FOO");
        let pending = primary.get_or_assign_edge_type_id("PENDING");

        let delta = SchemaDelta {
            added_schemaless_edge_types: vec!["SHARED".into(), "LINK".into()],
            ..Default::default()
        };
        let overlay = primary.with_overlay(&delta);
        assert_eq!(
            overlay.schema().edge_type_id_unified("SHARED"),
            Some(shared)
        );
        assert_eq!(overlay.schema().edge_type_id_unified("FOO"), Some(foo));
        let link = overlay
            .schema()
            .edge_type_id_unified("LINK")
            .expect("overlay name interned");
        assert!(is_schemaless_edge_type(link));
        assert_ne!(link, shared);
        assert_ne!(link, foo);
        assert_ne!(link, pending);
        assert_eq!(
            overlay.schema().edge_type_id_unified("PENDING"),
            Some(pending)
        );
        assert_eq!(
            overlay.edge_type_name_by_id_unified(link).as_deref(),
            Some("LINK")
        );
        // Primary never learns the fork's name.
        assert_eq!(primary.schema().edge_type_id_unified("LINK"), None);
        let mut names = overlay.schemaless_edge_type_names();
        names.sort();
        assert_eq!(names, vec!["FOO", "LINK", "SHARED"]);
        Ok(())
    }

    /// N threads racing `get_or_assign_edge_type_id` for the same new name
    /// must converge on a single id (the read-lock fast path double-checks
    /// under the write lock); a schema-defined type must win over the
    /// schemaless registry.
    #[tokio::test]
    async fn test_get_or_assign_edge_type_id_concurrent() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
        let path = ObjectStorePath::from("schema.json");
        let manager = Arc::new(SchemaManager::load_from_store(store, &path).await?);

        let mut handles = Vec::new();
        for _ in 0..16 {
            let m = manager.clone();
            handles.push(std::thread::spawn(move || {
                m.get_or_assign_edge_type_id("RACED")
            }));
        }
        let ids: Vec<u32> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert!(
            ids.iter().all(|&id| id == ids[0]),
            "all racers must observe one id, got {ids:?}"
        );
        // Fast path returns the same id afterwards.
        assert_eq!(manager.get_or_assign_edge_type_id("RACED"), ids[0]);

        // Schema-defined type wins over the schemaless registry.
        manager.add_label("A")?;
        let declared = manager.add_edge_type("DECLARED", vec!["A".into()], vec!["A".into()])?;
        assert_eq!(manager.get_or_assign_edge_type_id("DECLARED"), declared);
        Ok(())
    }

    /// Minting a brand-new schemaless edge type must bump `schema_version`
    /// (the plan cache keys on it; untyped traversals bake `all_edge_type_ids()`
    /// into the plan, so a stale plan would silently drop edges of the new
    /// type). Re-resolving an existing type must NOT bump. (review C5)
    /// A schemaless name is provisional until published: unlisted and
    /// unsaved, yet it keeps its id, so a later publish (a commit that holds
    /// the id) saves it under that id. Publishing bumps the version so the
    /// commit's `save_if_dirty` writes it; publishing twice does not.
    #[test]
    fn schemaless_name_is_provisional_until_published() -> Result<()> {
        let mut schema = Schema::default();
        let id = schema.get_or_assign_edge_type_id("PENDING");
        assert!(schema.schemaless_registry.is_provisional(id));
        assert_eq!(schema.schemaless_registry.names().count(), 0);
        assert_eq!(schema.schemaless_registry.all_names().count(), 1);
        assert_eq!(schema.get_or_assign_edge_type_id("PENDING"), id);

        let saved: Schema = serde_json::from_str(&serde_json::to_string(&schema)?)?;
        assert_eq!(saved.schemaless_registry.id_by_name("PENDING"), None);
        assert_eq!(saved.schemaless_registry.type_name_by_id(id), None);
        // The counter is saved, so the provisional id is never handed out again.
        let mut saved = saved;
        assert_ne!(saved.get_or_assign_edge_type_id("OTHER"), id);

        let v = schema.schema_version;
        assert!(schema.publish_schemaless_edge_types([id]));
        assert_eq!(schema.schema_version, v.wrapping_add(1));
        assert!(!schema.publish_schemaless_edge_types([id]));
        assert_eq!(schema.schema_version, v.wrapping_add(1));
        assert_eq!(
            schema.schemaless_registry.names().collect::<Vec<_>>(),
            vec!["PENDING"]
        );
        let saved: Schema = serde_json::from_str(&serde_json::to_string(&schema)?)?;
        assert_eq!(saved.schemaless_registry.id_by_name("PENDING"), Some(id));
        assert!(!saved.schemaless_registry.is_provisional(id));
        Ok(())
    }

    #[test]
    fn test_new_schemaless_edge_type_bumps_schema_version() {
        let mut schema = Schema::default();
        let v0 = schema.schema_version;

        let id1 = schema.get_or_assign_edge_type_id("FRESH");
        assert_eq!(
            schema.schema_version,
            v0.wrapping_add(1),
            "minting a new edge type must bump schema_version"
        );

        // Re-resolving the same type is a no-op — no further bump.
        let id1_again = schema.get_or_assign_edge_type_id("FRESH");
        assert_eq!(id1, id1_again);
        assert_eq!(
            schema.schema_version,
            v0.wrapping_add(1),
            "resolving an existing edge type must not bump schema_version"
        );

        // A second distinct new type bumps again.
        let _id2 = schema.get_or_assign_edge_type_id("OTHER");
        assert_eq!(
            schema.schema_version,
            v0.wrapping_add(2),
            "a second new edge type must bump schema_version again"
        );
    }

    /// L6: label/edge-type names with path separators, whitespace, or
    /// control chars are rejected at definition; benign names (incl. `.`)
    /// are accepted.
    #[test]
    fn a_type_nesting_is_bounded() {
        let nested = |n| (0..n).fold(DataType::Int64, |t, _| DataType::List(Box::new(t)));
        assert!(validate_declared_type(&nested(MAX_TYPE_NESTING)).is_ok());
        assert!(validate_declared_type(&nested(MAX_TYPE_NESTING + 1)).is_err());
        for level in ["LIST<", "map<string,", "list:", "map:string:"] {
            assert!(check_type_nesting(&level.repeat(MAX_TYPE_NESTING)).is_ok());
            assert!(check_type_nesting(&level.repeat(MAX_TYPE_NESTING + 1)).is_err());
        }
    }

    #[test]
    fn a_vector_width_is_bounded() {
        let vector = |dimensions| DataType::Vector { dimensions };
        assert!(validate_declared_type(&vector(MAX_VECTOR_DIMENSIONS)).is_ok());
        for wide in [
            vector(MAX_VECTOR_DIMENSIONS + 1),
            DataType::List(Box::new(vector(usize::MAX))),
            DataType::BinaryVector {
                dimensions: 1 << 31,
            },
        ] {
            let e = validate_declared_type(&wide).unwrap_err();
            assert!(e.to_string().contains("at most 65536"), "{e}");
        }
    }

    #[test]
    fn a_label_or_edge_type_has_any_name_but_an_empty_one() {
        let check = |name: &str| SchemaManager::validate_schema_element_name("Label", name);
        for name in [
            "Person", "My.Label", "edge_2", " ", "a/b", "a b", "a\nb", "a\\b", "x\0y",
        ] {
            assert!(check(name).is_ok(), "{name:?}");
        }
        assert!(check("").is_err());
        for unit in ["x", " ", "-", "\u{65e5}"] {
            for units in [40, 60, 255, 256, 10_000] {
                assert!(check(&unit.repeat(units)).is_ok(), "{units} of {unit:?}");
            }
        }
    }

    async fn memory_manager() -> (Arc<dyn ObjectStore>, ObjectStorePath, SchemaManager) {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = ObjectStorePath::from("catalog/schema.json");
        let manager = SchemaManager::load_from_store(store.clone(), &path)
            .await
            .unwrap();
        manager.add_label("Base").unwrap();
        manager.save().await.unwrap();
        (store, path, manager)
    }

    /// A build that fails part-way leaves the live catalog, its version and
    /// the stored catalog as they were.
    #[tokio::test]
    async fn transact_build_error_leaves_no_trace() {
        let (store, path, manager) = memory_manager().await;
        let before = manager.schema().schema_version;
        let err = manager
            .transact(
                |draft| {
                    draft.add_label("Ghost")?;
                    draft.add_property("Ghost", "_vid", DataType::String, true)
                },
                no_widening,
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("_vid"), "{err}");
        assert!(!manager.schema().labels.contains_key("Ghost"));
        assert_eq!(manager.schema().schema_version, before);
        manager.save_if_dirty().await.unwrap();
        let reopened = SchemaManager::load_from_store(store, &path).await.unwrap();
        assert!(!reopened.schema().labels.contains_key("Ghost"));
    }

    /// A failed widening publishes nothing.
    #[tokio::test]
    async fn transact_widen_error_leaves_no_trace() {
        let (_store, _path, manager) = memory_manager().await;
        let before = manager.schema().schema_version;
        let seen = std::sync::Mutex::new(None);
        let err = manager
            .transact(
                |draft| draft.add_property("Base", "p", DataType::Int64, true),
                |changes| {
                    *seen.lock().unwrap() = Some(changes);
                    async { Err(anyhow!("widen failed")) }
                },
            )
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "widen failed");
        assert_eq!(
            seen.lock()
                .unwrap()
                .as_ref()
                .map(|c| c.added_properties.clone()),
            Some(vec![("Base".to_string(), "p".to_string(), DataType::Int64)])
        );
        assert!(
            manager
                .schema()
                .properties
                .get("Base")
                .is_none_or(|p| !p.contains_key("p"))
        );
        assert_eq!(manager.schema().schema_version, before);
    }

    /// `no_widening` refuses a draft that adds a property.
    #[tokio::test]
    async fn transact_no_widening_refuses_an_added_property() {
        let (_store, _path, manager) = memory_manager().await;
        let err = manager
            .transact(
                |draft| draft.add_property("Base", "p", DataType::Int64, true),
                no_widening,
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("storage column"), "{err}");
        assert!(
            manager
                .schema()
                .properties
                .get("Base")
                .is_none_or(|p| p.is_empty())
        );
    }

    #[derive(Debug)]
    struct Refuse;

    impl crate::core::write_gate::WriteGate for Refuse {
        fn check(&self) -> anyhow::Result<()> {
            Err(anyhow!("fenced"))
        }
        fn trip(&self, _reason: String) {}
    }

    /// A refused save publishes nothing, and a later save does not write the
    /// refused change.
    #[tokio::test]
    async fn transact_save_error_leaves_no_trace() {
        let (_store, _path, manager) = memory_manager().await;
        manager.set_write_gate(Arc::new(Refuse));
        let err = manager
            .transact(|draft| draft.add_label("Ghost"), no_widening)
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "fenced");
        assert!(!manager.schema().labels.contains_key("Ghost"));
    }

    /// A success is saved and live.
    #[tokio::test]
    async fn transact_success_is_saved_and_live() {
        let (store, path, manager) = memory_manager().await;
        let id = manager
            .transact(|draft| draft.add_label("New"), no_widening)
            .await
            .unwrap();
        assert_eq!(manager.schema().labels["New"].id, id);
        let reopened = SchemaManager::load_from_store(store, &path).await.unwrap();
        assert_eq!(reopened.schema().labels["New"].id, id);
    }

    /// A synchronous mutation of the live catalog while the DDL widens is
    /// kept, the DDL is applied over it, and the next save writes both.
    #[tokio::test]
    async fn transact_keeps_a_concurrent_synchronous_mutation() {
        let (store, path, manager) = memory_manager().await;
        manager
            .transact(
                |draft| draft.add_label("Ddl"),
                |_| async {
                    // A committed name (a provisional one is never saved).
                    manager.get_or_assign_committed_edge_type_id("RACED");
                    Ok(())
                },
            )
            .await
            .unwrap();
        let live = manager.schema();
        assert!(live.labels.contains_key("Ddl"));
        assert!(live.schemaless_registry.id_by_name("RACED").is_some());
        manager.save_if_dirty().await.unwrap();
        let reopened = SchemaManager::load_from_store(store, &path).await.unwrap();
        assert!(reopened.schema().labels.contains_key("Ddl"));
        assert!(
            reopened
                .schema()
                .schemaless_registry
                .id_by_name("RACED")
                .is_some()
        );
    }

    /// A fork's merged view refuses DDL: it shares primary's catalog path.
    #[tokio::test]
    async fn transact_refuses_a_fork_overlay() {
        let (_store, _path, manager) = memory_manager().await;
        let fork = manager.with_overlay(&crate::core::fork::SchemaDelta::default());
        let err = fork
            .transact(|draft| draft.add_label("ForkOnly"), no_widening)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("forked session"), "{err}");
        assert!(!fork.schema().labels.contains_key("ForkOnly"));
    }

    /// Claims the label `Out` and the edge type `OUT`.
    #[derive(Debug)]
    struct Outside;

    impl NameClaims for Outside {
        fn claims(&self, kind: NameKind, name: &str) -> bool {
            matches!(
                (kind, name),
                (NameKind::Label, "Out") | (NameKind::EdgeType, "OUT")
            )
        }
    }

    /// A draft that brings in a name a plugin serves is refused before its
    /// storage is widened, however it names it.
    #[tokio::test]
    async fn transact_refuses_a_claimed_name() {
        let (_store, _path, manager) = memory_manager().await;
        let claims = Arc::new(Outside);
        let weak = Arc::downgrade(&claims);
        manager.set_name_claims(weak);
        let unique = |target| Constraint {
            name: "c".to_string(),
            constraint_type: ConstraintType::Unique {
                properties: vec!["p".to_string()],
            },
            target,
            enabled: true,
        };
        type Build<'a> = Box<dyn FnMut(&mut SchemaDraft<'_>) -> Result<()> + 'a>;
        let index = IndexDefinition::Scalar(ScalarIndexConfig {
            name: "i".to_string(),
            label: "Out".to_string(),
            properties: vec!["p".to_string()],
            index_type: ScalarIndexType::BTree,
            where_clause: None,
            metadata: IndexMetadata::default(),
            key: None,
        });
        let builds: [(&str, Build<'_>); 4] = [
            ("index", Box::new(|d| d.add_index(index.clone()))),
            ("label", Box::new(|d| d.add_label("Out").map(drop))),
            (
                "edge type",
                Box::new(|d| d.add_edge_type("OUT", vec![], vec![]).map(drop)),
            ),
            (
                "constraint",
                Box::new(|d| d.add_constraint(unique(ConstraintTarget::Label("Out".into())))),
            ),
        ];
        for (what, mut build) in builds {
            let mut widened = false;
            let refused = manager
                .transact(&mut build, |_| {
                    widened = true;
                    async { Ok(()) }
                })
                .await;
            let Err(err) = refused else {
                panic!("{what}: accepted");
            };
            assert!(err.downcast_ref::<crate::UniError>().is_some(), "{what}");
            assert!(err.to_string().contains("read-only"), "{what}: {err}");
            assert!(!widened, "{what}: storage was widened");
        }
        // A fork's view asks the same.
        let fork = manager.with_overlay(&crate::core::fork::SchemaDelta::default());
        assert!(
            fork.refuse_claimed([(NameKind::Label, "Out")], "declare")
                .is_err()
        );
        manager
            .transact(|draft| draft.add_label("OUT"), no_widening)
            .await
            .expect("only an edge type OUT is claimed");
    }

    /// An unchanged draft is not saved again but still writes a dirty catalog.
    #[tokio::test]
    async fn transact_unchanged_draft_saves_only_if_dirty() {
        let (store, path, manager) = memory_manager().await;
        // A committed name (a provisional one is never saved).
        manager.get_or_assign_committed_edge_type_id("DIRTY");
        manager
            .transact(|draft| draft.drop_label("Missing", true), no_widening)
            .await
            .unwrap();
        let reopened = SchemaManager::load_from_store(store, &path).await.unwrap();
        assert!(
            reopened
                .schema()
                .schemaless_registry
                .id_by_name("DIRTY")
                .is_some()
        );
    }
}

#[cfg(test)]
mod constraint_declaration_tests {
    use super::*;

    fn schema() -> Schema {
        let mut schema = Schema::default();
        let mut draft = SchemaDraft::new(&mut schema);
        draft.add_label("Person").unwrap();
        draft
            .add_property("Person", "email", DataType::String, true)
            .unwrap();
        draft
            .add_edge_type("KNOWS", vec!["Person".into()], vec!["Person".into()])
            .unwrap();
        draft
            .add_property("KNOWS", "since", DataType::Int64, true)
            .unwrap();
        schema
    }

    fn unique(props: &[&str]) -> ConstraintType {
        ConstraintType::Unique {
            properties: props.iter().map(|p| (*p).to_string()).collect(),
        }
    }

    fn add(schema: &mut Schema, decision: ConstraintDeclaration) -> String {
        match decision {
            ConstraintDeclaration::Add(c) => {
                let name = c.name.clone();
                schema.constraints.push(c);
                name
            }
            ConstraintDeclaration::AlreadyRecorded => panic!("expected Add"),
        }
    }

    #[test]
    fn unnamed_constraints_get_rule_derived_distinct_names() {
        let mut s = schema();
        let person = || ConstraintTarget::Label("Person".into());
        let d = s.name_new_constraint(None, person(), unique(&["email"]), false);
        assert_eq!(add(&mut s, d.unwrap()), "Person_email_unique");
        let check = |e: &str| ConstraintType::Check {
            expression: e.into(),
        };
        let first = s.name_new_constraint(None, person(), check("n.email <> \"x\""), false);
        assert_eq!(add(&mut s, first.unwrap()), "Person_email_check");
        let second = s.name_new_constraint(None, person(), check("n.email <> \"y\""), false);
        let second = add(&mut s, second.unwrap());
        assert!(second.starts_with("Person_email_check_"), "{second}");
        // Deterministic: the same rule on the same catalog gets the same name.
        s.constraints.pop();
        let again = s.name_new_constraint(None, person(), check("n.email <> \"y\""), false);
        assert_eq!(add(&mut s, again.unwrap()), second);
        let exists = s.name_new_constraint(
            None,
            ConstraintTarget::EdgeType("KNOWS".into()),
            ConstraintType::Exists {
                property: "since".into(),
            },
            false,
        );
        assert_eq!(add(&mut s, exists.unwrap()), "KNOWS_since_exists");
    }

    #[test]
    fn same_rule_and_taken_names_follow_if_not_exists() {
        let mut s = schema();
        let person = || ConstraintTarget::Label("Person".into());
        let d = s.name_new_constraint(Some("c"), person(), unique(&["email"]), false);
        add(&mut s, d.unwrap());
        // Same rule, any name.
        assert!(
            s.name_new_constraint(None, person(), unique(&["email"]), false)
                .is_err()
        );
        assert!(matches!(
            s.name_new_constraint(Some("other"), person(), unique(&["email"]), true),
            Ok(ConstraintDeclaration::AlreadyRecorded)
        ));
        // Name taken by another rule.
        let exists = ConstraintType::Exists {
            property: "email".into(),
        };
        assert!(
            s.name_new_constraint(Some("c"), person(), exists.clone(), false)
                .is_err()
        );
        assert!(matches!(
            s.name_new_constraint(Some("c"), person(), exists, true),
            Ok(ConstraintDeclaration::AlreadyRecorded)
        ));
    }

    #[test]
    fn unenforceable_declarations_are_refused() {
        let s = schema();
        let person = || ConstraintTarget::Label("Person".into());
        for (target, ctype) in [
            (ConstraintTarget::Label("Ghost".into()), unique(&["email"])),
            (person(), unique(&["undeclared"])),
            (person(), unique(&[])),
            (
                person(),
                ConstraintType::Check {
                    expression: "n.email > 1 AND n.email < 3".into(),
                },
            ),
            (
                person(),
                ConstraintType::Check {
                    expression: "n.email > n.other".into(),
                },
            ),
        ] {
            let r = s.name_new_constraint(None, target.clone(), ctype.clone(), false);
            let err = r.expect_err(&format!("{target:?} {ctype:?} was accepted"));
            assert!(
                matches!(
                    err.downcast_ref::<crate::UniError>(),
                    Some(crate::UniError::Schema { .. })
                ),
                "{err}"
            );
        }
    }

    #[test]
    fn check_grammar_is_validated() {
        use crate::core::check_constraint::supported_property;
        assert_eq!(supported_property("n.age >= 18").unwrap(), "age");
        assert_eq!(supported_property("(age<>\"x\")").unwrap(), "age");
        assert_eq!(supported_property("r.ok = true").unwrap(), "ok");
        assert!(supported_property("size(n.name) > 0").is_err());
        assert!(supported_property("n.a > n.b").is_err());
        assert!(supported_property("n.a > 1 OR n.a < 0").is_err());
    }
}

#[cfg(test)]
mod missing_required_property_tests {
    use super::*;
    use crate::Value;

    fn schema() -> Schema {
        let mut schema = Schema::default();
        let mut draft = SchemaDraft::new(&mut schema);
        draft
            .add_edge_type("KNOWS", vec!["P".into()], vec!["P".into()])
            .unwrap();
        draft
            .add_property("KNOWS", "since", DataType::Int64, false)
            .unwrap();
        draft
            .add_property("KNOWS", "a_req", DataType::Int64, false)
            .unwrap();
        draft
            .add_property("KNOWS", "note", DataType::String, true)
            .unwrap();
        schema
    }

    #[test]
    fn names_the_first_missing_or_null_not_null_property() {
        let schema = schema();
        let mut props = crate::Properties::new();
        assert_eq!(
            schema.missing_required_property("KNOWS", &props),
            Some("a_req")
        );
        props.insert("a_req".into(), Value::Int(1));
        assert_eq!(
            schema.missing_required_property("KNOWS", &props),
            Some("since")
        );
        props.insert("since".into(), Value::Null);
        assert_eq!(
            schema.missing_required_property("KNOWS", &props),
            Some("since")
        );
        props.insert("since".into(), Value::Int(2));
        assert_eq!(schema.missing_required_property("KNOWS", &props), None);
    }

    /// What an edge type declares is not about nodes of an undeclared label of
    /// its name, until that label is declared.
    #[test]
    fn an_edge_type_types_no_nodes() {
        let mut schema = schema();
        let labels = ["KNOWS".to_string(), "Other".to_string()];
        assert!(schema.label_properties("KNOWS").is_none());
        assert_eq!(*schema.typing_labels(&labels), labels[1..]);
        let mut draft = SchemaDraft::new(&mut schema);
        draft.add_label("KNOWS").unwrap();
        let since = &schema.label_properties("KNOWS").unwrap()["since"];
        assert!(since.nullable && since.required_on_write());
        assert_eq!(*schema.typing_labels(&labels), labels);
    }

    #[test]
    fn an_undeclared_entity_requires_nothing() {
        assert_eq!(
            schema().missing_required_property("OTHER", &crate::Properties::new()),
            None
        );
    }

    /// A `NOT NULL` declared over existing rows is stored nullable and still
    /// required on write.
    #[test]
    fn a_required_for_writes_property_is_required() {
        let mut schema = schema();
        let mut draft = SchemaDraft::new(&mut schema);
        draft
            .add_property("KNOWS", "weight", DataType::Int64, true)
            .unwrap();
        draft
            .set_required_for_writes("KNOWS", "weight", true)
            .unwrap();
        let mut props = crate::Properties::new();
        props.insert("a_req".into(), Value::Int(1));
        props.insert("since".into(), Value::Int(1));
        assert_eq!(
            schema.missing_required_property("KNOWS", &props),
            Some("weight")
        );
        props.insert("weight".into(), Value::Int(1));
        assert_eq!(schema.missing_required_property("KNOWS", &props), None);
    }

    /// Marking a property stored `NOT NULL` is refused: storage already
    /// requires it.
    #[test]
    fn a_stored_not_null_property_cannot_be_marked() {
        let mut schema = schema();
        let mut draft = SchemaDraft::new(&mut schema);
        assert!(
            draft
                .set_required_for_writes("KNOWS", "since", true)
                .is_err()
        );
        assert!(
            draft
                .set_required_for_writes("KNOWS", "nope", true)
                .is_err()
        );
    }

    /// The flag round-trips through the catalog JSON, and a catalog written
    /// before it existed loads with the flag off.
    #[test]
    fn required_for_writes_round_trips_and_older_catalogs_load() {
        let mut schema = schema();
        let mut draft = SchemaDraft::new(&mut schema);
        draft
            .add_property("KNOWS", "weight", DataType::Int64, true)
            .unwrap();
        draft
            .set_required_for_writes("KNOWS", "weight", true)
            .unwrap();
        let json = serde_json::to_string(&schema).unwrap();
        let back: Schema = serde_json::from_str(&json).unwrap();
        assert!(back.properties["KNOWS"]["weight"].required_for_writes);
        assert!(!back.properties["KNOWS"]["note"].required_for_writes);
        // Written only when set, so an unchanged catalog's JSON is unchanged.
        assert_eq!(json.matches("required_for_writes").count(), 1);
        let older = r#"{"type":"Int64","nullable":true,"added_in":1}"#;
        let meta: PropertyMeta = serde_json::from_str(older).unwrap();
        assert!(!meta.required_for_writes && !meta.required_on_write());
    }
}
