// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Cypher-specific User Defined Functions (UDFs) for DataFusion.
//!
//! This module provides UDFs for Cypher built-in functions that need to be
//! registered with the DataFusion SessionContext. These include:
//!
//! - `id(n)` - Returns the internal VID/EID of a node or relationship
//! - `type(r)` - Returns the type name of a relationship
//! - `keys(map)` - Returns the keys of a map or properties of a node/edge
//! - `properties(n)` - Returns all properties of a node or edge as a map
//! - `coalesce(...)` - Returns the first non-null argument
//! - `toInteger(x)` - Converts a value to an integer
//! - `toString(x)` - Converts a value to a string
//!
//! # Usage
//!
//! ```ignore
//! use uni_query::query::df_udfs::register_cypher_udfs;
//!
//! let ctx = SessionContext::new();
//! register_cypher_udfs(&ctx)?;
//! ```

use arrow::array::ArrayRef;
use arrow::datatypes::DataType;
use arrow_array::{
    Array, BooleanArray, FixedSizeBinaryArray, Float32Array, Float64Array, Int32Array, Int64Array,
    LargeBinaryArray, LargeStringArray, StringArray, UInt64Array,
};
use chrono::Offset;
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use uni_common::Value;
use uni_common::cypher_value_codec::handle::HandleScope;
use uni_common::value::EntityRef;
use uni_cypher::ast::BinaryOp;
use uni_store::storage::arrow_convert::values_to_array;

use super::expr_eval::{
    cypher_eq, cypher_type_name, eval_substring, eval_toboolean, eval_tointeger, eval_tostring,
    to_datafusion_err,
};

mod float_cmp;
mod in_list;
mod join_key;
mod sort_key;
pub use float_cmp::{
    CYPHER_FIRST_SEEN_UDAF, CYPHER_FLOAT_KEY_UDF, CYPHER_VALUE_KEY_UDF, FloatCmp,
    canonical_cypher_value, canonical_cypher_value_key, canonical_float,
    create_cypher_first_seen_udaf, create_cypher_float_compare_udf, create_cypher_float_key_udf,
    create_cypher_value_key_udf,
};
pub use join_key::encode_cypher_join_key;
pub use sort_key::encode_cypher_sort_key;

/// Generate a Cypher scalar UDF whose shell is entirely mechanical.
///
/// Most UDFs in this module differ in only four things: the constructor and
/// struct names, the registered `name()` string, the `Signature`, and the
/// declared `return_type`. Everything else — the unit struct holding a single
/// `Signature`, `new`, `impl_udf_eq_hash!`, `as_any`, `name`, `signature` —
/// used to be hand-copied ~30 lines at a time per UDF. This macro emits that
/// shell so only `invoke_with_args` is written by hand.
///
/// The `name:` string is matched by `df_expr.rs` at planning time, so it must
/// stay byte-identical to what the planner emits.
macro_rules! cypher_scalar_udf {
    (
        $(#[$ctor_meta:meta])*
        $ctor:ident => $struct:ident,
        name: $name:literal,
        signature: $sig:expr,
        return_type: $ret:expr,
        invoke($args:ident) $body:block
    ) => {
        $(#[$ctor_meta])*
        pub fn $ctor() -> ScalarUDF {
            ScalarUDF::new_from_impl($struct::new())
        }

        #[derive(Debug)]
        struct $struct {
            signature: Signature,
        }

        impl $struct {
            fn new() -> Self {
                Self { signature: $sig }
            }
        }

        impl_udf_eq_hash!($struct);

        impl ScalarUDFImpl for $struct {
            fn name(&self) -> &str {
                $name
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
                Ok($ret)
            }

            fn invoke_with_args(&self, $args: ScalarFunctionArgs) -> DFResult<ColumnarValue> $body
        }
    };
}

/// Macro to implement common UDF trait boilerplate.
///
/// Implements PartialEq, Eq, and Hash based on the UDF name.
macro_rules! impl_udf_eq_hash {
    ($type:ty) => {
        impl PartialEq for $type {
            fn eq(&self, other: &Self) -> bool {
                self.signature == other.signature
            }
        }

        impl Eq for $type {}

        impl Hash for $type {
            fn hash<H: Hasher>(&self, state: &mut H) {
                self.name().hash(state);
            }
        }
    };
}

/// Register all Cypher UDFs with the given SessionContext.
///
/// Only registers UDFs that are graph-specific or not available in DataFusion.
/// Type conversions (toInteger, toFloat, etc.) use CAST expressions instead.
/// String functions (left, right, substring, split) use DataFusion's built-ins.
///
/// # Errors
///
/// Returns an error if UDF registration fails.
pub fn register_cypher_udfs(ctx: &SessionContext) -> DFResult<()> {
    ctx.register_udf(create_id_udf());
    ctx.register_udf(create_created_at_udf());
    ctx.register_udf(create_updated_at_udf());
    ctx.register_udf(create_type_udf());
    ctx.register_udf(create_keys_udf());
    ctx.register_udf(create_properties_udf());
    ctx.register_udf(create_labels_udf());
    ctx.register_udf(create_nodes_udf());
    ctx.register_udf(create_relationships_udf());
    ctx.register_udf(create_range_udf());
    ctx.register_udf(create_index_udf());
    ctx.register_udf(create_startnode_udf());
    ctx.register_udf(create_endnode_udf());

    // Type conversion UDFs
    ctx.register_udf(create_to_integer_udf());
    ctx.register_udf(create_to_float_udf());
    ctx.register_udf(create_to_boolean_udf());

    // Bitwise UDFs
    ctx.register_udf(create_bitwise_or_udf());
    ctx.register_udf(create_bitwise_and_udf());
    ctx.register_udf(create_bitwise_xor_udf());
    ctx.register_udf(create_bitwise_not_udf());
    ctx.register_udf(create_shift_left_udf());
    ctx.register_udf(create_shift_right_udf());

    // Temporal UDFs: constructors, dotted functions, and clock functions
    for name in &[
        // Constructors
        "date",
        "time",
        "localtime",
        "localdatetime",
        "datetime",
        "duration",
        "btic",
        // Dotted functions
        "duration.between",
        "duration.inmonths",
        "duration.indays",
        "duration.inseconds",
        "datetime.fromepoch",
        "datetime.fromepochmillis",
        // Truncation
        "date.truncate",
        "time.truncate",
        "datetime.truncate",
        "localdatetime.truncate",
        "localtime.truncate",
        // Clock functions
        "datetime.transaction",
        "datetime.statement",
        "datetime.realtime",
        "date.transaction",
        "date.statement",
        "date.realtime",
        "time.transaction",
        "time.statement",
        "time.realtime",
        "localtime.transaction",
        "localtime.statement",
        "localtime.realtime",
        "localdatetime.transaction",
        "localdatetime.statement",
        "localdatetime.realtime",
    ] {
        ctx.register_udf(create_temporal_udf(name));
    }

    // Spatial UDFs: point constructor, distance, and bounding-box containment.
    for name in &["point", "distance", "point.withinbbox"] {
        ctx.register_udf(create_spatial_udf(name));
    }

    // Duration and temporal property accessor UDFs
    ctx.register_udf(create_duration_property_udf());
    ctx.register_udf(create_vector_distance_udf());
    ctx.register_udf(create_temporal_property_udf());
    ctx.register_udf(create_tostring_udf());
    ctx.register_udf(create_cypher_sort_key_udf());
    ctx.register_udf(create_cypher_join_key_udf());
    ctx.register_udf(create_has_null_udf());
    ctx.register_udf(create_cypher_size_udf());

    // String matching UDFs (used by CypherStringMatchExpr in expr_compiler)
    ctx.register_udf(create_cypher_starts_with_udf());
    ctx.register_udf(create_cypher_ends_with_udf());
    ctx.register_udf(create_cypher_contains_udf());

    // List comparison UDF for lexicographic ordering
    ctx.register_udf(create_cypher_list_compare_udf());

    // Boolean XOR UDF (3-valued logic with null propagation)
    ctx.register_udf(create_cypher_xor_udf());
    ctx.register_udf(create_cypher_and_udf());
    ctx.register_udf(create_cypher_or_udf());
    ctx.register_udf(create_cypher_regex_udf());
    ctx.register_udf(create_cypher_pow_udf());

    // CypherValue-aware comparison UDFs (decode LargeBinary values before comparing)
    ctx.register_udf(create_cypher_equal_udf());
    ctx.register_udf(create_cypher_not_equal_udf());
    ctx.register_udf(create_cypher_gt_udf());
    ctx.register_udf(create_cypher_gt_eq_udf());
    ctx.register_udf(create_cypher_lt_udf());
    ctx.register_udf(create_cypher_lt_eq_udf());

    // Float comparisons and equivalence keys with openCypher semantics
    // (`-0.0 = 0.0`, NaN compares false) instead of Arrow's total order.
    for op in FloatCmp::ALL {
        ctx.register_udf(create_cypher_float_compare_udf(op));
    }
    ctx.register_udf(create_cypher_float_key_udf());
    ctx.register_udf(create_cypher_value_key_udf());

    // CypherValue to bool UDF (for boolean context: WHERE, CASE WHEN)
    ctx.register_udf(create_cv_to_bool_udf());

    // CypherValue arithmetic UDFs
    ctx.register_udf(create_cypher_add_udf());
    ctx.register_udf(create_cypher_sub_udf());
    ctx.register_udf(create_cypher_mul_udf());
    ctx.register_udf(create_cypher_div_udf());
    ctx.register_udf(create_cypher_mod_udf());

    // Map projection UDF
    ctx.register_udf(create_map_project_udf());

    // List assembly UDF (heterogeneous args → CypherValue array)
    ctx.register_udf(create_make_cypher_list_udf());

    // Cypher IN UDF (handles json-encoded and CypherValue list types)
    ctx.register_udf(create_cypher_in_udf());

    // Label check on a whole-entity value (no flat `_labels` column)
    ctx.register_udf(create_cypher_has_labels_udf());

    // List concatenation, append, slice, tail, reverse, and CV-wrapping UDFs
    ctx.register_udf(create_cypher_list_concat_udf());
    ctx.register_udf(create_cypher_list_append_udf());
    ctx.register_udf(create_cypher_list_slice_udf());
    ctx.register_udf(create_cypher_tail_udf());
    ctx.register_udf(create_cypher_head_udf());
    ctx.register_udf(create_cypher_last_udf());
    ctx.register_udf(create_cypher_reverse_udf());
    ctx.register_udf(create_cypher_substring_udf());
    ctx.register_udf(create_cypher_split_udf());
    ctx.register_udf(create_cypher_list_to_cv_udf());
    ctx.register_udf(create_cypher_scalar_to_cv_udf());

    // Temporal extraction UDFs (year, month, day, etc.)
    for name in &["year", "month", "day", "hour", "minute", "second"] {
        ctx.register_udf(create_temporal_udf(name));
    }

    // CypherValue-to-Float64 conversion UDF (for SUM/AVG on LargeBinary columns)
    ctx.register_udf(cypher_number_udf());

    // Similarity scoring UDF
    ctx.register_udf(create_similar_to_udf());
    ctx.register_udf(create_vector_similarity_udf());
    ctx.register_udf(create_sparse_similar_to_udf());

    // Cypher-aware aggregate UDAFs
    ctx.register_udaf(create_cypher_min_udaf());
    ctx.register_udaf(create_cypher_max_udaf());
    ctx.register_udaf(create_cypher_sum_udaf());
    ctx.register_udaf(create_cypher_avg_udaf());
    ctx.register_udaf(create_cypher_collect_udaf());

    // Cypher percentileDisc/percentileCont UDAFs
    ctx.register_udaf(create_cypher_percentile_disc_udaf());
    ctx.register_udaf(create_cypher_percentile_cont_udaf());

    // BTIC scalar UDFs
    register_btic_scalar_udfs(ctx)?;
    ctx.register_udf(ScalarUDF::new_from_impl(CrdtValuesUdf::new()));

    // BTIC aggregation UDAFs
    ctx.register_udaf(create_btic_min_udaf());
    ctx.register_udaf(create_btic_max_udaf());
    ctx.register_udaf(create_btic_span_agg_udaf());
    ctx.register_udaf(create_btic_count_at_udaf());

    Ok(())
}

/// Register user-defined custom scalar functions from a [`crate::custom_functions::CustomFunctionRegistry`]
/// as DataFusion UDFs on the given session context.
///
/// Legacy instance-scope path retained for the `CustomFunctionRegistry`
/// shadow registry; the plugin-registry path
/// (`register_plugin_scalar_udfs`, in the `uni-query` crate) is the
/// forward direction.
pub fn register_custom_udfs(
    ctx: &SessionContext,
    registry: &crate::custom_functions::CustomFunctionRegistry,
) -> DFResult<()> {
    for (name, func) in registry.iter() {
        // Register with both lowercase and uppercase so that resolve_udfs
        // finds the UDF regardless of the case the user writes in Cypher.
        let lower = name.to_lowercase();
        ctx.register_udf(ScalarUDF::new_from_impl(CustomScalarUdf::new(
            lower,
            func.clone(),
        )));
        // name is already UPPERCASE from the registry
        ctx.register_udf(ScalarUDF::new_from_impl(CustomScalarUdf::new(
            name.to_string(),
            func.clone(),
        )));
    }
    Ok(())
}

/// Adapter that wraps a [`CustomScalarFn`] as a DataFusion `ScalarUDFImpl`.
///
/// Uses `LargeBinary` (CypherValue encoding) as the return type, matching
/// the convention used by other Cypher UDFs in this module.
struct CustomScalarUdf {
    name: String,
    func: crate::custom_functions::CustomScalarFn,
    signature: Signature,
}

impl CustomScalarUdf {
    fn new(name: String, func: crate::custom_functions::CustomScalarFn) -> Self {
        Self {
            signature: Signature::new(TypeSignature::VariadicAny, Volatility::Volatile),
            name,
            func,
        }
    }
}

impl std::fmt::Debug for CustomScalarUdf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CustomScalarUdf")
            .field("name", &self.name)
            .finish()
    }
}

impl_udf_eq_hash!(CustomScalarUdf);

impl ScalarUDFImpl for CustomScalarUdf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::LargeBinary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let func = &self.func;
        invoke_cypher_udf(args, &DataType::LargeBinary, |vals| {
            func(vals).map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
        })
    }
}

// ============================================================================
// id(node) -> Int64
// ============================================================================

/// Create the `id` UDF for getting vertex/edge internal IDs.
///
/// Returns the internal VID or EID of a node or relationship.
pub fn create_id_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(IdUdf::new())
}

#[derive(Debug)]
struct IdUdf {
    signature: Signature,
}

impl IdUdf {
    fn new() -> Self {
        Self {
            // `Any`, not `Exact(UInt64)`: an entity that reached here as a
            // CypherValue blob — anything that has been through `collect()` and
            // `UNWIND` — is a `LargeBinary`, and an exact signature would reject
            // it before `invoke` could decode it.
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(IdUdf);

impl ScalarUDFImpl for IdUdf {
    fn name(&self) -> &str {
        "id"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.is_empty() {
            return Err(datafusion::error::DataFusionError::Execution(
                "id(): requires 1 argument".to_string(),
            ));
        }
        // Normalize storage identity bits before expressions evaluate them.
        // Result decoding alone is too late: an unsigned comparison would
        // already have judged an ephemeral id greater than zero.
        let arg = args.args[0].clone();
        match arg.data_type() {
            DataType::Int64 => Ok(arg),
            DataType::UInt64 => match arg {
                ColumnarValue::Scalar(ScalarValue::UInt64(id)) => Ok(ColumnarValue::Scalar(
                    ScalarValue::Int64(id.map(|id| id as i64)),
                )),
                ColumnarValue::Array(array) => {
                    let ids = array.as_any().downcast_ref::<UInt64Array>().unwrap();
                    let signed: Int64Array = ids.iter().map(|id| id.map(|id| id as i64)).collect();
                    Ok(ColumnarValue::Array(Arc::new(signed)))
                }
                _ => unreachable!("UInt64 columnar value"),
            },
            DataType::LargeBinary => {
                let array = arg.to_array(args.number_rows)?;
                let blobs = array
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .ok_or_else(|| {
                        datafusion::error::DataFusionError::Execution(
                            "id(): expected a LargeBinary entity column".to_string(),
                        )
                    })?;
                let ids: Int64Array = (0..blobs.len())
                    .map(|i| {
                        if blobs.is_null(i) {
                            return Ok(None);
                        }
                        let value = uni_common::cypher_value_codec::decode(blobs.value(i))
                            .map_err(|e| {
                                datafusion::error::DataFusionError::Execution(format!(
                                    "id(): the argument failed to decode: {e}"
                                ))
                            })?;
                        Ok(entity_identity(&value).map(|id| id as i64))
                    })
                    .collect::<DFResult<_>>()?;
                Ok(ColumnarValue::Array(Arc::new(ids)))
            }
            // An entity carried as the query layer's own struct column — what a
            // `CASE` over an entity variable materialises, as the guarded
            // `startNode(r)` rewrite on an OPTIONAL hop does. Identity already
            // understood the `UInt64` and `LargeBinary` spellings; this is the
            // third shape the query layer builds, and it had no accessor (#234).
            // The struct's own null is the entity being absent, and must win
            // over whatever the id field holds on that row.
            DataType::Struct(fields) => {
                let array = arg.to_array(args.number_rows)?;
                let entities = array
                    .as_any()
                    .downcast_ref::<arrow::array::StructArray>()
                    .ok_or_else(|| {
                        datafusion::error::DataFusionError::Execution(
                            "id(): expected a struct entity column".to_string(),
                        )
                    })?;
                let id_field = fields
                    .iter()
                    .position(|f| f.name() == "_vid" || f.name() == "_eid")
                    .ok_or_else(|| {
                        datafusion::error::DataFusionError::Execution(format!(
                            "id(): struct entity column carries no `_vid` or `_eid` field, got {fields:?}"
                        ))
                    })?;
                let column = entities.column(id_field);
                let unsigned = column.as_any().downcast_ref::<UInt64Array>();
                let signed = column.as_any().downcast_ref::<Int64Array>();
                if unsigned.is_none() && signed.is_none() {
                    return Err(datafusion::error::DataFusionError::Execution(
                        "id(): struct entity column's identity field is not an id".to_string(),
                    ));
                }
                let out: Int64Array = (0..entities.len())
                    .map(|i| {
                        if entities.is_null(i) || column.is_null(i) {
                            None
                        } else if let Some(ids) = unsigned {
                            Some(ids.value(i) as i64)
                        } else {
                            Some(signed.unwrap().value(i))
                        }
                    })
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            other => {
                let array = arg.to_array(args.number_rows)?;
                arrow::compute::cast(&array, &DataType::Int64)
                    .map(ColumnarValue::Array)
                    .map_err(|_| {
                        datafusion::error::DataFusionError::Execution(format!(
                            "id(): expected an entity or an identity column, got {other}"
                        ))
                    })
            }
        }
    }
}

/// The id of an entity, whichever way it is encoded.
///
/// A typed `Value::Node` / `Value::Edge` and the `Value::Map` form carrying
/// `_vid` / `_eid` are both live representations of the same thing, and code that
/// handles only one of them silently does nothing for the other.
pub(crate) fn entity_identity(value: &Value) -> Option<u64> {
    // The map arm read `_vid`/`_eid` as integers, so an entity spelling its id
    // `_id` — the serde round-trip of a `Value::Node` — or carrying the string
    // form `"Vid(7)"` resolved to `None`, and `id(x)` returned NULL for an
    // entity sitting right there in the row. It also cast a negative id with
    // `as u64`, wrapping to `u64::MAX` rather than rejecting it (#234).
    value.entity_ref().map(|e| match e {
        EntityRef::Vertex(vid) => vid.as_u64(),
        EntityRef::Edge(eid) => eid.as_u64(),
    })
}

// ============================================================================
// created_at(node_or_rel) / updated_at(node_or_rel) -> Timestamp(ns, UTC)
// ============================================================================

/// Create the `created_at` UDF for getting the creation timestamp of a
/// node or relationship.
///
/// Returns the wall-clock time at which the row was first inserted, as a
/// UTC `Timestamp(Nanosecond)`. Passthrough fallback — the planner
/// normally rewrites `created_at(n)` to `n._created_at` before reaching
/// DataFusion, but the UDF is registered so any code path that skips the
/// rewrite yields a clean error rather than "unknown function".
pub fn create_created_at_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(SystemTimestampUdf::new("created_at"))
}

/// Create the `updated_at` UDF for getting the most-recent write-touch
/// timestamp of a node or relationship.
///
/// Bumps on any successful CREATE/SET/MERGE that targets the row,
/// including same-value writes. Passthrough fallback (see
/// [`create_created_at_udf`]).
pub fn create_updated_at_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(SystemTimestampUdf::new("updated_at"))
}

#[derive(Debug)]
struct SystemTimestampUdf {
    name: &'static str,
    signature: Signature,
}

impl SystemTimestampUdf {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            signature: Signature::new(
                TypeSignature::Exact(vec![DataType::Timestamp(
                    arrow_schema::TimeUnit::Nanosecond,
                    Some("UTC".into()),
                )]),
                Volatility::Immutable,
            ),
        }
    }
}

impl_udf_eq_hash!(SystemTimestampUdf);

impl ScalarUDFImpl for SystemTimestampUdf {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Timestamp(
            arrow_schema::TimeUnit::Nanosecond,
            Some("UTC".into()),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        // Passthrough: the planner rewrites `created_at(n)` /
        // `updated_at(n)` to `n._created_at` / `n._updated_at` before
        // DataFusion sees the call. If we get here, the column is
        // already a Timestamp(ns, UTC).
        if args.args.is_empty() {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "{}(): requires 1 argument",
                self.name
            )));
        }
        Ok(args.args[0].clone())
    }
}

// ============================================================================
// type(relationship) -> String
// ============================================================================

/// Create the `type` UDF for getting relationship type names.
///
/// Returns the type name of a relationship as a string.
pub fn create_type_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(TypeUdf::new())
}

#[derive(Debug)]
struct TypeUdf {
    signature: Signature,
}

impl TypeUdf {
    fn new() -> Self {
        Self {
            // Accept any type: Utf8 for normal edge columns, LargeBinary for
            // CypherValue-encoded values (e.g. from heterogeneous list comprehensions),
            // and Null for null propagation.
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(TypeUdf);

impl ScalarUDFImpl for TypeUdf {
    fn name(&self) -> &str {
        "type"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.is_empty() {
            return Err(datafusion::error::DataFusionError::Execution(
                "type(): requires 1 argument".to_string(),
            ));
        }
        let output_type = DataType::Utf8;
        invoke_cypher_udf(args, &output_type, |val_args| {
            if val_args.is_empty() {
                return Err(datafusion::error::DataFusionError::Execution(
                    "type(): requires 1 argument".to_string(),
                ));
            }
            let val = &val_args[0];
            match val {
                // A relationship reaches here in either encoding. Only the map
                // form was handled, so `type(r)` on a native `Value::Edge`
                // raised "requires a relationship argument" for an argument that
                // is exactly that (#234).
                Value::Edge(edge) => Ok(Value::String(edge.edge_type.clone())),
                // Edge represented as a map (from CypherValue encoding). Read
                // through the accessor: this arm knew only `_type` holding a
                // *name*, so an edge straight out of CREATE — which spells the
                // type as a numeric id — was rejected as not a relationship.
                // Without a schema here an id cannot become a name, so it is
                // still an error, but a different and honest one.
                Value::Map(map) => match Value::Map(map.clone()).edge_type_ref() {
                    Some(uni_common::value::EdgeTypeRef::Name(t)) => Ok(Value::String(t)),
                    Some(uni_common::value::EdgeTypeRef::Id(id)) => {
                        Err(datafusion::error::DataFusionError::Execution(format!(
                            "type(): relationship carries edge-type id {id} with no name; \
                             the type name was not projected into this row"
                        )))
                    }
                    None => Err(datafusion::error::DataFusionError::Execution(
                        "TypeError: InvalidArgumentValue - type() requires a relationship argument"
                            .to_string(),
                    )),
                },
                Value::Null => Ok(Value::Null),
                _ => Err(datafusion::error::DataFusionError::Execution(
                    "TypeError: InvalidArgumentValue - type() requires a relationship argument"
                        .to_string(),
                )),
            }
        })
    }
}

// ============================================================================
// keys(map) -> List<String>
// ============================================================================

/// Create the `keys` UDF for getting map keys.
///
/// Returns the keys of a map or the property names of a node/edge.
pub fn create_keys_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(KeysUdf::new())
}

#[derive(Debug)]
struct KeysUdf {
    signature: Signature,
}

impl KeysUdf {
    fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(KeysUdf);

impl ScalarUDFImpl for KeysUdf {
    fn name(&self) -> &str {
        "keys"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::List(Arc::new(
            arrow::datatypes::Field::new_list_field(DataType::Utf8, true),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let output_type = self.return_type(&[])?;
        invoke_cypher_udf(args, &output_type, |val_args| {
            if val_args.is_empty() {
                return Err(datafusion::error::DataFusionError::Execution(
                    "keys(): requires 1 argument".to_string(),
                ));
            }

            let arg = &val_args[0];
            let keys = match arg {
                // An OPTIONAL MATCH that found nothing reaches here as a struct
                // of null columns rather than a null struct; its identity
                // column is the tell (see `properties()` below).
                Value::Map(map) if is_null_entity_struct(map) => return Ok(Value::Null),
                // One definition for every encoding (#234). A null-valued
                // property does not exist on an entity, so it is dropped; on a
                // plain map (a literal or a parameter) a null value is a
                // legitimate entry and its key is kept.
                Value::Map(_) | Value::Node(_) | Value::Edge(_) => arg
                    .property_names()
                    .unwrap_or_default()
                    .into_iter()
                    .map(Value::String)
                    .collect(),
                Value::Null => {
                    return Ok(Value::Null);
                }
                _ => {
                    // Not a map/object, return empty list or error?
                    // Cypher: keys(non-map) returns empty list or errors depending on type.
                    vec![]
                }
            };

            Ok(Value::List(keys))
        })
    }
}

// ============================================================================
// properties(entity) -> Map (all user-visible properties as a map)
// ============================================================================

/// Whether `map` is the struct an OPTIONAL MATCH builds for an entity it did
/// not find: the identity column (`_vid` for a node, `_eid` for an edge) is
/// present and null.
///
/// `add_structural_projection` builds a `named_struct` from the entity's
/// individual columns, which yields a valid struct of null fields rather than a
/// null struct. A plain map (`properties({name: 'foo'})`) has no identity
/// column, so it is never mistaken for one.
fn is_null_entity_struct(map: &std::collections::HashMap<String, Value>) -> bool {
    map.get("_vid")
        .or_else(|| map.get("_eid"))
        .is_some_and(Value::is_null)
}

pub fn create_properties_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(PropertiesUdf::new())
}

#[derive(Debug)]
struct PropertiesUdf {
    signature: Signature,
}

impl PropertiesUdf {
    fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(PropertiesUdf);

impl ScalarUDFImpl for PropertiesUdf {
    fn name(&self) -> &str {
        "properties"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        // Return as LargeBinary (CypherValue-encoded map)
        Ok(DataType::LargeBinary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let output_type = self.return_type(&[])?;
        invoke_cypher_udf(args, &output_type, |val_args| {
            if val_args.is_empty() {
                return Err(datafusion::error::DataFusionError::Execution(
                    "properties(): requires 1 argument".to_string(),
                ));
            }

            let arg = &val_args[0];
            match arg {
                Value::Map(map) => {
                    // Detect null entities from OPTIONAL MATCH: when the entity's
                    // identity field (_vid for nodes, _eid for edges) is present
                    // but null, the entire entity is null. This happens because
                    // add_structural_projection builds a named_struct from
                    // individual columns, producing a valid struct with all-null
                    // fields rather than a null struct.
                    // Note: only check when the field EXISTS — regular maps passed
                    // to properties() (e.g. properties({name: 'foo'})) won't have
                    // these fields and should proceed normally.
                    if is_null_entity_struct(map) {
                        return Ok(Value::Null);
                    }

                    // An entity, in any of its map encodings: a null-valued
                    // property does not exist on it. A declared label's
                    // columns sit flattened beside `_all_props: null`, so an
                    // unset declared property arrived here as a null entry and
                    // `properties(n)` listed it.
                    if let Some(props) = arg.entity_properties() {
                        return Ok(Value::Map(props));
                    }
                    // A plain map keeps its null entries.
                    let source = uni_common::value::entity_property_container(map).unwrap_or(map);
                    let filtered: std::collections::HashMap<String, Value> = source
                        .iter()
                        .filter(|(k, _)| !uni_common::core::schema::is_reserved_property_name(k))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    Ok(Value::Map(filtered))
                }
                // Native encodings. Falling through to `Value::Null` meant
                // `properties(n)` silently returned null for an entity that was
                // present — the same shape as the map arm above, one encoding
                // short (#234).
                Value::Node(_) | Value::Edge(_) => {
                    Ok(Value::Map(arg.entity_properties().unwrap_or_default()))
                }
                _ => Ok(Value::Null),
            }
        })
    }
}

// ============================================================================
// index(container, index) -> Any (CypherValue)
// ============================================================================

pub fn create_index_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(IndexUdf::new())
}

#[derive(Debug)]
struct IndexUdf {
    signature: Signature,
}

impl IndexUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(IndexUdf);

impl ScalarUDFImpl for IndexUdf {
    fn name(&self) -> &str {
        "index"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        // Return LargeBinary (CypherValue) so downstream result conversion can decode it.
        Ok(DataType::LargeBinary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let output_type = self.return_type(&[])?;
        invoke_cypher_udf(args, &output_type, |val_args| {
            if val_args.len() != 2 {
                return Err(datafusion::error::DataFusionError::Execution(
                    "index(): requires 2 arguments".to_string(),
                ));
            }

            let container = &val_args[0];
            let index = &val_args[1];

            // Strict integer-only index extraction — no coercion from string/float.
            // Integers from UNWIND now arrive as Value::Int via native Int64 columns
            // or CypherValue LargeBinary encoding.
            let index_as_int = index.as_i64();

            let result = match container {
                Value::List(arr) => {
                    if let Some(i) = index_as_int {
                        let idx = if i < 0 {
                            let pos = arr.len() as i64 + i;
                            if pos < 0 { -1 } else { pos }
                        } else {
                            i
                        };
                        if idx >= 0 && (idx as usize) < arr.len() {
                            arr[idx as usize].clone()
                        } else {
                            Value::Null
                        }
                    } else if index.is_null() {
                        Value::Null
                    } else {
                        return Err(datafusion::error::DataFusionError::Execution(format!(
                            "TypeError: InvalidArgumentType - list index must be an integer, got: {:?}",
                            index
                        )));
                    }
                }
                // A declared `VECTOR` column reads back as `Value::Vector`;
                // it indexes like the list it was written as.
                Value::Vector(vec) => {
                    if let Some(i) = index_as_int {
                        let idx = if i < 0 { vec.len() as i64 + i } else { i };
                        if idx >= 0 && (idx as usize) < vec.len() {
                            Value::Float(f64::from(vec[idx as usize]))
                        } else {
                            Value::Null
                        }
                    } else if index.is_null() {
                        Value::Null
                    } else {
                        return Err(datafusion::error::DataFusionError::Execution(format!(
                            "TypeError: InvalidArgumentType - list index must be an integer, got: {:?}",
                            index
                        )));
                    }
                }
                Value::Map(map) => {
                    if let Some(key) = index.as_str() {
                        // Check top-level first
                        if let Some(val) = map.get(key) {
                            val.clone()
                        } else if let Some(props) =
                            uni_common::value::entity_property_container(map)
                        {
                            // A schemaless entity's `_all_props`, or a
                            // serialised one's `properties`.
                            props.get(key).cloned().unwrap_or(Value::Null)
                        } else {
                            Value::Null
                        }
                    } else if !index.is_null() {
                        return Err(datafusion::error::DataFusionError::Execution(
                            "index(): map index must be a string".to_string(),
                        ));
                    } else {
                        Value::Null
                    }
                }
                Value::Node(node) => {
                    if let Some(key) = index.as_str() {
                        // System fields come from the entity, not from its user
                        // properties. The `Value::Map` arm above answers `_vid`
                        // because the map literally carries that key; a native
                        // `Value::Node` carries it in `node.vid`, so looking it
                        // up as a property found nothing and returned NULL.
                        //
                        // The two encodings are produced by different operators
                        // for the same vertex — a scan projection makes the map,
                        // a pattern comprehension makes the `Node` — so the same
                        // vertex answered `n._vid` differently depending on which
                        // one produced it. A DISTINCT downstream then separated
                        // two rows holding that one vertex, because one of them
                        // had the NULL (#234, #235).
                        match key {
                            "_vid" | "_id" => Value::Int(node.vid.as_u64() as i64),
                            "_labels" => Value::List(
                                node.labels.iter().cloned().map(Value::String).collect(),
                            ),
                            _ => node.properties.get(key).cloned().unwrap_or(Value::Null),
                        }
                    } else if !index.is_null() {
                        return Err(datafusion::error::DataFusionError::Execution(
                            "index(): node index must be a string".to_string(),
                        ));
                    } else {
                        Value::Null
                    }
                }
                Value::Edge(edge) => {
                    if let Some(key) = index.as_str() {
                        // Twin of the node arm above.
                        match key {
                            "_eid" | "_id" => Value::Int(edge.eid.as_u64() as i64),
                            "_type" | "_type_name" => Value::String(edge.edge_type.clone()),
                            "_src" | "_src_vid" => Value::Int(edge.src.as_u64() as i64),
                            "_dst" | "_dst_vid" => Value::Int(edge.dst.as_u64() as i64),
                            _ => edge.properties.get(key).cloned().unwrap_or(Value::Null),
                        }
                    } else if !index.is_null() {
                        return Err(datafusion::error::DataFusionError::Execution(
                            "index(): edge index must be a string".to_string(),
                        ));
                    } else {
                        Value::Null
                    }
                }
                Value::Null => Value::Null,
                _ => {
                    return Err(datafusion::error::DataFusionError::Execution(format!(
                        "TypeError: InvalidArgumentType - cannot index into {:?}",
                        container
                    )));
                }
            };

            Ok(result)
        })
    }
}

// ============================================================================
// labels(node) -> List<String>
// ============================================================================

pub fn create_labels_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(LabelsUdf::new())
}

#[derive(Debug)]
struct LabelsUdf {
    signature: Signature,
}

impl LabelsUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(LabelsUdf);

impl ScalarUDFImpl for LabelsUdf {
    fn name(&self) -> &str {
        "labels"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::List(Arc::new(
            arrow::datatypes::Field::new_list_field(DataType::Utf8, true),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let output_type = self.return_type(&[])?;
        invoke_cypher_udf(args, &output_type, |val_args| {
            if val_args.is_empty() {
                return Err(datafusion::error::DataFusionError::Execution(
                    "labels(): requires 1 argument".to_string(),
                ));
            }

            let node = &val_args[0];
            match node {
                // A vertex reaches here in either encoding, and only the map
                // form was handled — so `labels(n)` on a native `Value::Node`
                // raised "requires a node argument" for an argument that is
                // exactly that (#234).
                Value::Node(n) => Ok(Value::List(
                    n.labels.iter().cloned().map(Value::String).collect(),
                )),
                Value::Map(map) => {
                    if let Some(Value::List(arr)) = map.get("_labels") {
                        Ok(Value::List(arr.clone()))
                    } else {
                        // Map without _labels key is not a node
                        Err(datafusion::error::DataFusionError::Execution(
                            "TypeError: InvalidArgumentValue - labels() requires a node argument"
                                .to_string(),
                        ))
                    }
                }
                Value::Null => Ok(Value::Null),
                _ => Err(datafusion::error::DataFusionError::Execution(
                    "TypeError: InvalidArgumentValue - labels() requires a node argument"
                        .to_string(),
                )),
            }
        })
    }
}

// ============================================================================
// nodes(path) -> List<Node>
// ============================================================================

cypher_scalar_udf! {
    create_nodes_udf => NodesUdf,
    name: "nodes",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    let output_type = DataType::LargeBinary;
    invoke_cypher_udf(args, &output_type, |val_args| {
        if val_args.is_empty() {
            return Err(datafusion::error::DataFusionError::Execution(
                "nodes(): requires 1 argument".to_string(),
            ));
        }

        let path = &val_args[0];
        let nodes = match path {
            // The `Value::Path` arm, without which a real path answered Null.
            // Only the legacy map encoding was handled, so `nodes(p)` worked
            // wherever a path arrived as a map and silently emptied wherever it
            // arrived as a path. `expr_eval::eval_nodes` has always had both.
            Value::Path(p) => Value::List(p.nodes.iter().cloned().map(Value::Node).collect()),
            Value::Map(map) => map.get("nodes").cloned().unwrap_or(Value::Null),
            // Null in, null out — the Cypher convention for a function applied
            // to a missing value, and the one case where a null answer is a
            // real answer rather than an absent one.
            Value::Null => Value::Null,
            // Anything else is a type error. This used to answer `Null`, which
            // is indistinguishable from "a path with no nodes" and from "the
            // encoding was not recognised" — the reading that let a missing
            // `Value::Path` arm go unnoticed here for as long as it did.
            // `expr_eval::eval_nodes` has always errored.
            other => {
                return Err(datafusion::error::DataFusionError::Execution(format!(
                    "TypeError: InvalidArgumentValue - nodes() expects a Path, got {}",
                    other.type_name()
                )));
            }
        };

        Ok(nodes)
    })
    }
}

// ============================================================================
// relationships(path) -> List<Relationship>
// ============================================================================

cypher_scalar_udf! {
    create_relationships_udf => RelationshipsUdf,
    name: "relationships",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    let output_type = DataType::LargeBinary;
    invoke_cypher_udf(args, &output_type, |val_args| {
        if val_args.is_empty() {
            return Err(datafusion::error::DataFusionError::Execution(
                "relationships(): requires 1 argument".to_string(),
            ));
        }

        let path = &val_args[0];
        let rels = match path {
            // See `nodes`: the same arm was missing here, so `relationships(p)`
            // answered Null for a path that arrived as a path rather than as
            // the legacy map.
            Value::Path(p) => Value::List(p.edges.iter().cloned().map(Value::Edge).collect()),
            Value::Map(map) => map.get("relationships").cloned().unwrap_or(Value::Null),
            // See `nodes`: null in, null out; anything else is a type error
            // rather than an empty-looking answer.
            Value::Null => Value::Null,
            other => {
                return Err(datafusion::error::DataFusionError::Execution(format!(
                    "TypeError: InvalidArgumentValue - relationships() expects a Path, got {}",
                    other.type_name()
                )));
            }
        };

        Ok(rels)
    })
    }
}

// ============================================================================
// startNode(relationship) -> Node
// ============================================================================

cypher_scalar_udf! {
    /// Create the `startnode` UDF for getting the start node of a relationship.
    ///
    /// At translation time, all known node variable columns are appended as extra arguments
    /// so the UDF can find the matching node by VID at runtime.
    create_startnode_udf => StartNodeUdf,
    name: "startnode",
    signature: Signature::new(TypeSignature::VariadicAny, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    let output_type = DataType::LargeBinary;
    invoke_cypher_udf(args, &output_type, |val_args| {
        startnode_endnode_impl(val_args, true)
    })
    }
}

// ============================================================================
// endNode(relationship) -> Node
// ============================================================================

cypher_scalar_udf! {
    /// Create the `endnode` UDF for getting the end node of a relationship.
    create_endnode_udf => EndNodeUdf,
    name: "endnode",
    signature: Signature::new(TypeSignature::VariadicAny, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    let output_type = DataType::LargeBinary;
    invoke_cypher_udf(args, &output_type, |val_args| {
        startnode_endnode_impl(val_args, false)
    })
    }
}

/// Shared implementation for startNode/endNode UDFs.
///
/// `val_args[0]` is the edge (cv_encoded), `val_args[1..]` are node variables.
/// For `is_start=true`, finds the node matching `_src_vid`; for `false`, `_dst_vid`.
fn startnode_endnode_impl(val_args: &[Value], is_start: bool) -> DFResult<Value> {
    if val_args.is_empty() {
        let fn_name = if is_start { "startNode" } else { "endNode" };
        return Err(datafusion::error::DataFusionError::Execution(format!(
            "{fn_name}(): requires at least 1 argument"
        )));
    }

    let edge_val = &val_args[0];
    let target_vid = extract_endpoint_vid(edge_val, is_start);

    let target_vid = match target_vid {
        Some(vid) => vid,
        None => return Ok(Value::Null),
    };

    // Search node arguments (args[1..]) for a matching _vid
    for node_val in val_args.iter().skip(1) {
        if let Some(vid) = extract_vid(node_val)
            && vid == target_vid
        {
            return Ok(node_val.clone());
        }
    }

    // No node argument matched the endpoint. This used to answer with a map
    // holding only `_vid`, which reads as a node and answers `id()` correctly
    // while every property on it is NULL — the silent trade #188 refused in
    // writing, and the shape #187's remaining case produced.
    //
    // The endpoint is materialised by `EndpointHydrateExec` wherever the
    // planner can reach the relationship. Somewhere it could not, so say so
    // rather than return a node that is not one.
    let fn_name = if is_start { "startNode" } else { "endNode" };
    Err(datafusion::error::DataFusionError::Execution(format!(
        "{fn_name}(): the relationship's endpoint (vid {target_vid}) is not \
         available in this scope, so its properties cannot be read. This is a \
         planner gap; please file an issue with the query."
    )))
}

/// Extract the src or dst VID from an edge value.
fn extract_endpoint_vid(val: &Value, is_start: bool) -> Option<u64> {
    // Through the accessor, which knows every spelling of the endpoints in
    // both encodings — this was the third place to enumerate them by hand.
    if let Some((src, dst)) = val.edge_endpoints()
        && let Some(vid) = if is_start { src } else { dst }
    {
        return Some(vid.as_u64());
    }
    // A nested whole node under `_startNode`/`_endNode`, which is a shape the
    // accessor does not cover: the endpoint is the node, not an id.
    if let Value::Map(map) = val {
        let node_key = if is_start { "_startNode" } else { "_endNode" };
        if let Some(node_val) = map.get(node_key) {
            return extract_vid(node_val);
        }
    }
    None
}

/// Extract the VID of a node argument.
///
/// Delegates to [`uni_common::Value::entity_vid`]: the narrow reader is the
/// right one here, because this decides whether a *node argument* is the
/// endpoint being looked for. A lenient reader would let a plain integer column
/// match an endpoint by coincidence and be returned as the node.
///
/// Recognising only `Value::Map` — as this did — meant a node arriving in its
/// native `Value::Node` encoding never matched, and `startNode(r)` silently
/// returned the vid-only stand-in instead of the node, so `startNode(r).name`
/// came back NULL. A structural projection used to always yield the map form,
/// which is why that was unreachable; it no longer does, so this is now the
/// path a node argument actually takes.
fn extract_vid(val: &Value) -> Option<u64> {
    val.entity_vid().map(|vid| vid.as_u64())
}

// ============================================================================
// range(start, end, [step]) -> List<Int64>
// ============================================================================

/// Extract one row of a `range()` argument as an `i64`, coercing from any
/// integer type.
///
/// Returns `Ok(None)` for a null, whether a typed or untyped null scalar, a
/// null array slot, or an encoded Cypher null: `range` is null-in/null-out.
/// Rejects floats, booleans, strings, lists, and maps with
/// `InvalidArgumentType`.
fn extract_i64_range_arg(arg: &ColumnarValue, row_idx: usize, name: &str) -> DFResult<Option<i64>> {
    let type_err = || {
        datafusion::error::DataFusionError::Execution(format!(
            "ArgumentError: InvalidArgumentType - range() {name} must be an integer"
        ))
    };
    let owned;
    let sv = match arg {
        ColumnarValue::Scalar(sv) => sv,
        ColumnarValue::Array(arr) => {
            owned = ScalarValue::try_from_array(arr, row_idx)?;
            &owned
        }
    };
    if sv.is_null() {
        return Ok(None);
    }
    match sv {
        ScalarValue::Int8(Some(v)) => Ok(Some(i64::from(*v))),
        ScalarValue::Int16(Some(v)) => Ok(Some(i64::from(*v))),
        ScalarValue::Int32(Some(v)) => Ok(Some(i64::from(*v))),
        ScalarValue::Int64(Some(v)) => Ok(Some(*v)),
        ScalarValue::UInt8(Some(v)) => Ok(Some(i64::from(*v))),
        ScalarValue::UInt16(Some(v)) => Ok(Some(i64::from(*v))),
        ScalarValue::UInt32(Some(v)) => Ok(Some(i64::from(*v))),
        ScalarValue::UInt64(Some(v)) => i64::try_from(*v).map(Some).map_err(|_| {
            datafusion::error::DataFusionError::Execution(format!(
                "ArgumentError: NumberOutOfRange - range() {name} {v} exceeds the integer range"
            ))
        }),
        ScalarValue::LargeBinary(Some(bytes)) => match scalar_binary_to_value(bytes)? {
            Value::Null => Ok(None),
            v => v.as_i64().map(Some).ok_or_else(type_err),
        },
        _ => Err(type_err()),
    }
}

/// Create the `range` UDF for generating integer ranges.
pub fn create_range_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(RangeUdf::new())
}

#[derive(Debug)]
struct RangeUdf {
    signature: Signature,
}

impl RangeUdf {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }
}

impl_udf_eq_hash!(RangeUdf);

impl ScalarUDFImpl for RangeUdf {
    fn name(&self) -> &str {
        "range"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::List(Arc::new(
            arrow::datatypes::Field::new_list_field(DataType::Int64, true),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() < 2 || args.args.len() > 3 {
            return Err(datafusion::error::DataFusionError::Execution(
                "range(): requires 2 or 3 arguments".to_string(),
            ));
        }

        let len = args
            .args
            .iter()
            .find_map(|arg| match arg {
                ColumnarValue::Array(arr) => Some(arr.len()),
                _ => None,
            })
            .unwrap_or(1);

        let mut list_builder =
            arrow_array::builder::ListBuilder::new(arrow_array::builder::Int64Builder::new());

        for row_idx in 0..len {
            let start = extract_i64_range_arg(&args.args[0], row_idx, "start");
            let end = extract_i64_range_arg(&args.args[1], row_idx, "end");
            let step = if args.args.len() == 3 {
                extract_i64_range_arg(&args.args[2], row_idx, "step")
            } else {
                Ok(Some(1))
            };
            // Null in, null out: a null bound or step makes this row null,
            // ahead of every other check, so a non-integer or a zero step in
            // another position does not raise.
            let any_null = [&start, &end, &step].iter().any(|a| matches!(a, Ok(None)));
            if any_null {
                list_builder.append_null();
                continue;
            }
            let (Some(start), Some(end), Some(step)) = (start?, end?, step?) else {
                list_builder.append_null();
                continue;
            };

            if step == 0 {
                return Err(datafusion::error::DataFusionError::Execution(
                    "ArgumentError: NumberOutOfRange - range() step cannot be zero".to_string(),
                ));
            }

            if step > 0 && start <= end {
                let mut current = start;
                while current <= end {
                    list_builder.values().append_value(current);
                    // checked_add: a range ending at/near i64::MAX must stop, not
                    // overflow (the interpreted path uses checked_add too).
                    match current.checked_add(step) {
                        Some(n) => current = n,
                        None => break,
                    }
                }
            } else if step < 0 && start >= end {
                let mut current = start;
                while current >= end {
                    list_builder.values().append_value(current);
                    match current.checked_add(step) {
                        Some(n) => current = n,
                        None => break,
                    }
                }
            }
            // Else: direction and step are inconsistent -> append an empty list row.
            list_builder.append(true);
        }

        let list_arr = Arc::new(list_builder.finish()) as ArrayRef;
        if len == 1
            && args
                .args
                .iter()
                .all(|arg| matches!(arg, ColumnarValue::Scalar(_)))
        {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &list_arr, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(list_arr))
        }
    }
}

// ============================================================================
// Bitwise Functions (uni.bitwise.*)
// ============================================================================

/// Invoke a binary bitwise operation on two Int64 arguments.
///
/// Consolidates the matching logic for all binary bitwise UDFs. A NULL operand
/// gives NULL; an operation that has no answer (a shift by an amount outside
/// `0..=63`) is an error.
fn invoke_binary_bitwise_op<F>(
    args: &ScalarFunctionArgs,
    name: &str,
    op: F,
) -> DFResult<ColumnarValue>
where
    F: Fn(i64, i64) -> DFResult<i64>,
{
    use arrow_array::Int64Array;
    use datafusion::common::ScalarValue;
    use datafusion::error::DataFusionError;

    if args.args.len() != 2 {
        return Err(DataFusionError::Execution(format!(
            "{}(): requires exactly 2 arguments",
            name
        )));
    }

    let left = &args.args[0];
    let right = &args.args[1];

    match (left, right) {
        (
            ColumnarValue::Scalar(ScalarValue::Int64(l)),
            ColumnarValue::Scalar(ScalarValue::Int64(r)),
        ) => {
            let out = match (l, r) {
                (Some(l), Some(r)) => Some(op(*l, *r)?),
                _ => None,
            };
            Ok(ColumnarValue::Scalar(ScalarValue::Int64(out)))
        }
        _ => {
            let rows = args.number_rows;
            let l_arr = left.to_array(rows)?;
            let r_arr = right.to_array(rows)?;
            let l_arr = l_arr.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                DataFusionError::Execution(format!("{}(): left argument must be an integer", name))
            })?;
            let r_arr = r_arr.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                DataFusionError::Execution(format!("{}(): right argument must be an integer", name))
            })?;

            let result: Int64Array = l_arr
                .iter()
                .zip(r_arr.iter())
                .map(|(l, r)| match (l, r) {
                    (Some(l), Some(r)) => op(l, r).map(Some),
                    _ => Ok(None),
                })
                .collect::<DFResult<_>>()?;

            Ok(ColumnarValue::Array(Arc::new(result)))
        }
    }
}

/// Shift `value` by `amount` bits, or fail when `amount` is outside `0..=63`.
pub(crate) fn checked_bit_shift(
    name: &str,
    value: i64,
    amount: i64,
    left: bool,
) -> std::result::Result<i64, String> {
    u32::try_from(amount)
        .ok()
        .and_then(|amount| {
            if left {
                value.checked_shl(amount)
            } else {
                value.checked_shr(amount)
            }
        })
        .ok_or_else(|| format!("{name}(): the shift amount must be between 0 and 63, got {amount}"))
}

/// Invoke a unary bitwise operation on a single Int64 argument.
///
/// Consolidates the matching logic for unary bitwise UDFs.
fn invoke_unary_bitwise_op<F>(
    args: &ScalarFunctionArgs,
    name: &str,
    op: F,
) -> DFResult<ColumnarValue>
where
    F: Fn(i64) -> i64,
{
    use arrow_array::Int64Array;
    use datafusion::common::ScalarValue;
    use datafusion::error::DataFusionError;

    if args.args.len() != 1 {
        return Err(DataFusionError::Execution(format!(
            "{}(): requires exactly 1 argument",
            name
        )));
    }

    let operand = &args.args[0];

    match operand {
        ColumnarValue::Scalar(ScalarValue::Int64(Some(v))) => {
            Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(op(*v)))))
        }
        ColumnarValue::Array(arr) => {
            let arr = arr.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                DataFusionError::Execution(format!("{}(): array must be Int64", name))
            })?;

            let result: Int64Array = arr.iter().map(|v| v.map(&op)).collect();

            Ok(ColumnarValue::Array(Arc::new(result)))
        }
        _ => Err(DataFusionError::Execution(format!(
            "{}(): invalid argument type",
            name
        ))),
    }
}

/// Macro to define a binary bitwise UDF with minimal boilerplate.
///
/// Takes the struct name, UDF name string, and the bitwise operation as a closure.
macro_rules! define_binary_bitwise_udf {
    ($struct_name:ident, $udf_name:literal, $op:expr) => {
        #[derive(Debug)]
        struct $struct_name {
            signature: Signature,
        }

        impl $struct_name {
            fn new() -> Self {
                Self {
                    signature: Signature::exact(
                        vec![DataType::Int64, DataType::Int64],
                        Volatility::Immutable,
                    ),
                }
            }
        }

        impl_udf_eq_hash!($struct_name);

        impl ScalarUDFImpl for $struct_name {
            fn name(&self) -> &str {
                $udf_name
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
                Ok(DataType::Int64)
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
                invoke_binary_bitwise_op(&args, $udf_name, $op)
            }
        }
    };
}

/// Macro to define a unary bitwise UDF with minimal boilerplate.
///
/// Takes the struct name, UDF name string, and the bitwise operation as a closure.
macro_rules! define_unary_bitwise_udf {
    ($struct_name:ident, $udf_name:literal, $op:expr) => {
        #[derive(Debug)]
        struct $struct_name {
            signature: Signature,
        }

        impl $struct_name {
            fn new() -> Self {
                Self {
                    signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable),
                }
            }
        }

        impl_udf_eq_hash!($struct_name);

        impl ScalarUDFImpl for $struct_name {
            fn name(&self) -> &str {
                $udf_name
            }

            fn signature(&self) -> &Signature {
                &self.signature
            }

            fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
                Ok(DataType::Int64)
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
                invoke_unary_bitwise_op(&args, $udf_name, $op)
            }
        }
    };
}

// Define all binary bitwise UDFs using the macro
define_binary_bitwise_udf!(BitwiseOrUdf, "uni.bitwise.or", |l, r| Ok(l | r));
define_binary_bitwise_udf!(BitwiseAndUdf, "uni.bitwise.and", |l, r| Ok(l & r));
define_binary_bitwise_udf!(BitwiseXorUdf, "uni.bitwise.xor", |l, r| Ok(l ^ r));
// Registered lower-case: function calls are resolved by their lower-cased name,
// so `uni.bitwise.shiftLeft(...)` looks up `uni.bitwise.shiftleft`.
define_binary_bitwise_udf!(ShiftLeftUdf, "uni.bitwise.shiftleft", |l, r| {
    checked_bit_shift("uni.bitwise.shiftLeft", l, r, true)
        .map_err(datafusion::error::DataFusionError::Execution)
});
define_binary_bitwise_udf!(ShiftRightUdf, "uni.bitwise.shiftright", |l, r| {
    checked_bit_shift("uni.bitwise.shiftRight", l, r, false)
        .map_err(datafusion::error::DataFusionError::Execution)
});

// Define the unary bitwise NOT UDF using the macro
define_unary_bitwise_udf!(BitwiseNotUdf, "uni.bitwise.not", |v| !v);

/// Create the `uni.bitwise.or` UDF for bitwise OR operations.
pub fn create_bitwise_or_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(BitwiseOrUdf::new())
}

/// Create the `uni.bitwise.and` UDF for bitwise AND operations.
pub fn create_bitwise_and_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(BitwiseAndUdf::new())
}

/// Create the `uni.bitwise.xor` UDF for bitwise XOR operations.
pub fn create_bitwise_xor_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(BitwiseXorUdf::new())
}

/// Create the `uni.bitwise.not` UDF for bitwise NOT operations.
pub fn create_bitwise_not_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(BitwiseNotUdf::new())
}

/// Create the `uni.bitwise.shiftLeft` UDF for left shift operations.
pub fn create_shift_left_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(ShiftLeftUdf::new())
}

/// Create the `uni.bitwise.shiftRight` UDF for right shift operations.
pub fn create_shift_right_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(ShiftRightUdf::new())
}

// ============================================================================
// Temporal UDFs — delegate to eval_datetime_function in datetime.rs
// ============================================================================

/// Create a temporal UDF that delegates to `eval_datetime_function`.
///
/// Accepts variadic Utf8 arguments and returns Utf8 (or Int64 for extraction
/// functions like year/month/day). Internally converts Arrow scalars to
/// `uni_common::Value`, calls the datetime module (which still uses
/// `serde_json::Value` internally), and converts back.
fn create_temporal_udf(name: &str) -> ScalarUDF {
    ScalarUDF::new_from_impl(TemporalUdf::new(name.to_string()))
}

#[derive(Debug)]
struct TemporalUdf {
    name: String,
    signature: Signature,
}

impl TemporalUdf {
    fn new(name: String) -> Self {
        Self {
            name,
            // Accept zero or more args of any type — the datetime module validates.
            // OneOf is required because VariadicAny alone rejects zero-arg calls.
            signature: Signature::new(
                TypeSignature::OneOf(vec![
                    TypeSignature::Exact(vec![]),
                    TypeSignature::VariadicAny,
                ]),
                Volatility::Immutable,
            ),
        }
    }
}

impl_udf_eq_hash!(TemporalUdf);

impl ScalarUDFImpl for TemporalUdf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        let name = self.name.to_lowercase();
        match name.as_str() {
            // Extraction functions return Int64
            "year" | "month" | "day" | "hour" | "minute" | "second" => Ok(DataType::Int64),
            // Temporal constructors use LargeBinary (CypherValue codec) to preserve
            // timezone names, Duration components, and nanosecond precision through
            // the DataFusion pipeline. Constant-folded calls bypass UDFs entirely.
            // duration.inMonths/inDays/inSeconds compute durations between two temporal
            // values and return Duration compound types, not plain integers.
            "datetime"
            | "localdatetime"
            | "date"
            | "time"
            | "localtime"
            | "duration"
            | "date.truncate"
            | "time.truncate"
            | "datetime.truncate"
            | "localdatetime.truncate"
            | "localtime.truncate"
            | "duration.between"
            | "duration.inmonths"
            | "duration.indays"
            | "duration.inseconds"
            | "datetime.fromepoch"
            | "datetime.fromepochmillis"
            | "datetime.transaction"
            | "datetime.statement"
            | "datetime.realtime"
            | "date.transaction"
            | "date.statement"
            | "date.realtime"
            | "time.transaction"
            | "time.statement"
            | "time.realtime"
            | "localtime.transaction"
            | "localtime.statement"
            | "localtime.realtime"
            | "localdatetime.transaction"
            | "localdatetime.statement"
            | "localdatetime.realtime"
            | "btic" => Ok(DataType::LargeBinary),
            _ => Ok(DataType::Utf8),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let func_name = self.name.to_uppercase();
        let output_type = self.return_type(&[])?;
        invoke_cypher_udf(args, &output_type, |val_args| {
            crate::datetime::eval_datetime_function(&func_name, val_args).map_err(|e| {
                // Keeps a typed refusal (an unknown or contradictory map
                // key is an `InvalidArgument`) as the source of the text.
                match uni_common::carry(format!("{}(): {}", self.name, e), e) {
                    uni_common::Carried::Typed(c) => {
                        datafusion::error::DataFusionError::External(Box::new(c))
                    }
                    uni_common::Carried::Text(m) => {
                        datafusion::error::DataFusionError::Execution(m)
                    }
                }
            })
        })
    }
}

/// Create a UDF for a Cypher spatial function, delegating to the interpreter.
///
/// Handles `point`, `distance`, and `point.withinBBox` by forwarding to
/// [`eval_spatial_function`](crate::spatial::eval_spatial_function). Registering
/// these as DataFusion UDFs lets spatial calls run inside DataFusion-planned
/// queries (e.g. `RETURN distance(a.loc, b.loc)`), not only the row-at-a-time
/// interpreter path.
fn create_spatial_udf(name: &str) -> ScalarUDF {
    ScalarUDF::new_from_impl(SpatialUdf::new(name.to_string()))
}

#[derive(Debug)]
struct SpatialUdf {
    name: String,
    signature: Signature,
}

impl SpatialUdf {
    fn new(name: String) -> Self {
        Self {
            name,
            signature: Signature::new(TypeSignature::VariadicAny, Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(SpatialUdf);

impl ScalarUDFImpl for SpatialUdf {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        match self.name.to_lowercase().as_str() {
            // distance() returns meters (geographic) or Euclidean units (cartesian).
            "distance" => Ok(DataType::Float64),
            // point.withinBBox() is a containment predicate.
            "point.withinbbox" => Ok(DataType::Boolean),
            // point() yields a point map, carried through DataFusion via the
            // CypherValue codec exactly like the temporal constructors.
            _ => Ok(DataType::LargeBinary),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let func_name = self.name.to_uppercase();
        let output_type = self.return_type(&[])?;
        invoke_cypher_udf(args, &output_type, |val_args| {
            crate::spatial::eval_spatial_function(&func_name, val_args).map_err(|e| {
                // Keeps a typed refusal (an unknown or contradictory map
                // key is an `InvalidArgument`) as the source of the text.
                match uni_common::carry(format!("{}(): {}", self.name, e), e) {
                    uni_common::Carried::Typed(c) => {
                        datafusion::error::DataFusionError::External(Box::new(c))
                    }
                    uni_common::Carried::Text(m) => {
                        datafusion::error::DataFusionError::Execution(m)
                    }
                }
            })
        })
    }
}

/// Create the `vector_distance` UDF, routing to [`eval_vector_distance`].
///
/// Registering it as a DataFusion UDF lets `VECTOR_DISTANCE(a, b[, metric])`
/// run inside DataFusion-planned queries (e.g. `RETURN VECTOR_DISTANCE(...)`),
/// not only the row-at-a-time interpreter path. Supports every metric the
/// evaluator does — `cosine`/`l2`/`dot`/`l1` over dense vectors and
/// `hamming`/`jaccard` over binary vectors.
///
/// [`eval_vector_distance`]: crate::expr_eval::eval_vector_distance
fn create_vector_distance_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(VectorDistanceUdf::new())
}

#[derive(Debug)]
struct VectorDistanceUdf {
    signature: Signature,
}

impl VectorDistanceUdf {
    fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::VariadicAny, Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(VectorDistanceUdf);

impl ScalarUDFImpl for VectorDistanceUdf {
    fn name(&self) -> &str {
        "vector_distance"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let output_type = DataType::Float64;
        invoke_cypher_udf(args, &output_type, |val_args| {
            if val_args.len() < 2 || val_args.len() > 3 {
                return Err(datafusion::error::DataFusionError::Execution(
                    "vector_distance() requires 2 or 3 arguments".to_string(),
                ));
            }
            let metric = if val_args.len() == 3 {
                val_args[2].as_str().ok_or_else(|| {
                    datafusion::error::DataFusionError::Execution(
                        "vector_distance() metric must be a string".to_string(),
                    )
                })?
            } else {
                "cosine"
            };
            crate::expr_eval::eval_vector_distance(&val_args[0], &val_args[1], metric).map_err(
                |e| {
                    datafusion::error::DataFusionError::Execution(format!("vector_distance(): {e}"))
                },
            )
        })
    }
}

/// Create a UDF for accessing duration component properties.
///
/// Called as `_duration_property(duration_string, component_name)`.
/// Returns an Int64 value for the requested component.
fn create_duration_property_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(DurationPropertyUdf::new())
}

#[derive(Debug)]
struct DurationPropertyUdf {
    signature: Signature,
}

impl DurationPropertyUdf {
    fn new() -> Self {
        Self {
            signature: Signature::new(
                TypeSignature::Exact(vec![DataType::Utf8, DataType::Utf8]),
                Volatility::Immutable,
            ),
        }
    }
}

impl_udf_eq_hash!(DurationPropertyUdf);

impl ScalarUDFImpl for DurationPropertyUdf {
    fn name(&self) -> &str {
        "_duration_property"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let output_type = self.return_type(&[])?;
        invoke_cypher_udf(args, &output_type, |val_args| {
            if val_args.len() != 2 {
                return Err(datafusion::error::DataFusionError::Execution(
                    "_duration_property(): requires 2 arguments (duration_string, component)"
                        .to_string(),
                ));
            }

            let dur_string_owned;
            let dur_str = match &val_args[0] {
                Value::String(s) => s.as_str(),
                Value::Temporal(uni_common::TemporalValue::Duration { .. }) => {
                    dur_string_owned = val_args[0].to_string();
                    &dur_string_owned
                }
                Value::Null => return Ok(Value::Null),
                _ => {
                    return Err(datafusion::error::DataFusionError::Execution(
                        "_duration_property(): duration must be a string or temporal duration"
                            .to_string(),
                    ));
                }
            };
            let component = match &val_args[1] {
                Value::String(s) => s,
                _ => {
                    return Err(datafusion::error::DataFusionError::Execution(
                        "_duration_property(): component must be a string".to_string(),
                    ));
                }
            };

            crate::datetime::eval_duration_accessor(dur_str, component).map_err(|e| {
                datafusion::error::DataFusionError::Execution(format!(
                    "_duration_property(): {}",
                    e
                ))
            })
        })
    }
}

/// Create a UDF for `toString()` that handles temporal types.
///
/// Converts any Value to its string representation. For temporals,
/// uses the canonical Display format. For other types, uses natural formatting.
pub fn create_tostring_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(ToStringUdf::new())
}

#[derive(Debug)]
struct ToStringUdf {
    signature: Signature,
}

impl ToStringUdf {
    fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(ToStringUdf);

impl ScalarUDFImpl for ToStringUdf {
    fn name(&self) -> &str {
        "tostring"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let output_type = self.return_type(&[])?;
        invoke_cypher_udf(args, &output_type, |val_args| {
            if val_args.is_empty() {
                return Err(datafusion::error::DataFusionError::Execution(
                    "toString(): requires 1 argument".to_string(),
                ));
            }
            eval_tostring(&val_args[0]).map_err(to_datafusion_err)
        })
    }
}

/// Create a UDF for accessing temporal component properties.
///
/// Called as `_temporal_property(temporal_value, component_name)`.
/// Returns a LargeBinary-encoded value (some accessors return strings, most return integers).
fn create_temporal_property_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(TemporalPropertyUdf::new())
}

#[derive(Debug)]
struct TemporalPropertyUdf {
    signature: Signature,
}

impl TemporalPropertyUdf {
    fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(TemporalPropertyUdf);

impl ScalarUDFImpl for TemporalPropertyUdf {
    fn name(&self) -> &str {
        "_temporal_property"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::LargeBinary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let output_type = self.return_type(&[])?;
        invoke_cypher_udf(args, &output_type, |val_args| {
            if val_args.len() != 2 {
                return Err(datafusion::error::DataFusionError::Execution(
                    "_temporal_property(): requires 2 arguments (temporal_value, component)"
                        .to_string(),
                ));
            }

            let component = match &val_args[1] {
                Value::String(s) => s.clone(),
                _ => {
                    return Err(datafusion::error::DataFusionError::Execution(
                        "_temporal_property(): component must be a string".to_string(),
                    ));
                }
            };

            crate::datetime::eval_temporal_accessor_value(&val_args[0], &component).map_err(|e| {
                datafusion::error::DataFusionError::Execution(format!(
                    "_temporal_property(): {}",
                    e
                ))
            })
        })
    }
}

/// Downcast an `ArrayRef` to a concrete Arrow array type, returning a
/// `DataFusionError::Execution` on failure.
macro_rules! downcast_arr {
    ($arr:expr, $array_type:ty) => {
        $arr.as_any().downcast_ref::<$array_type>().ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(format!(
                "Failed to downcast to {}",
                stringify!($array_type)
            ))
        })?
    };
}

/// Convert a string slice to `Value`, attempting JSON parse for object/array/quoted-string prefixes.
fn string_to_value(s: &str) -> Value {
    if (s.starts_with('{') || s.starts_with('[') || s.starts_with('"'))
        && let Ok(obj) = serde_json::from_str::<serde_json::Value>(s)
    {
        return Value::from(obj);
    }
    Value::String(s.to_string())
}

/// Extract a `uni_common::Value` directly from an Arrow array at a given row.
///
/// This bypasses the `ScalarValue` intermediate allocation for common types,
/// significantly reducing overhead in UDF execution. Falls back to the
/// `ScalarValue::try_from_array` -> `scalar_to_value` path for complex types.
fn get_value_from_array(
    arr: &ArrayRef,
    row: usize,
    field: Option<&arrow::datatypes::Field>,
) -> DFResult<Value> {
    if arr.is_null(row) {
        return Ok(Value::Null);
    }

    match arr.data_type() {
        DataType::LargeBinary => {
            let typed = downcast_arr!(arr, LargeBinaryArray);
            let bytes = typed.value(row);
            // A raw `DataType::Bytes` argument column carries the `uni_raw_bytes`
            // marker; read it verbatim instead of mis-decoding via the tagged
            // codec (which reads byte[0] as a type tag). (#93/#100 family)
            if field.is_some_and(|f| {
                f.metadata()
                    .get("uni_raw_bytes")
                    .is_some_and(|v| v == "true")
            }) {
                return Ok(Value::Bytes(bytes.to_vec()));
            }
            if let Ok(val) = uni_common::cypher_value_codec::decode(bytes) {
                return Ok(val);
            }
            // UNWIND may produce JSON-encoded binary; try plain JSON decode.
            // A blob that is neither codec-tagged nor JSON used to become
            // `Value::Null`, so an undecodable row read as a legitimately
            // absent one. This fn returns `DFResult`; say so.
            serde_json::from_slice::<serde_json::Value>(bytes)
                .map(Value::from)
                .map_err(|e| {
                    datafusion::error::DataFusionError::Execution(format!(
                        "LargeBinary value decodes as neither a CypherValue nor JSON: {e}"
                    ))
                })
        }
        DataType::Int64 => Ok(Value::Int(downcast_arr!(arr, Int64Array).value(row))),
        DataType::Float64 => Ok(Value::Float(downcast_arr!(arr, Float64Array).value(row))),
        DataType::Utf8 => Ok(string_to_value(downcast_arr!(arr, StringArray).value(row))),
        DataType::LargeUtf8 => Ok(string_to_value(
            downcast_arr!(arr, LargeStringArray).value(row),
        )),
        DataType::Boolean => Ok(Value::Bool(downcast_arr!(arr, BooleanArray).value(row))),
        // An engine `UInt64` is an identity: its bits, not a value (see `Value::from_id_bits`).
        DataType::UInt64 => Ok(Value::from_id_bits(
            downcast_arr!(arr, UInt64Array).value(row),
        )),
        DataType::Int32 => Ok(Value::Int(downcast_arr!(arr, Int32Array).value(row) as i64)),
        DataType::Float32 => Ok(Value::Float(
            downcast_arr!(arr, Float32Array).value(row) as f64
        )),
        // Lists: decode via `arrow_to_value` directly so a `uni_raw_bytes`-marked child
        // (e.g. a raw-`Bytes` list literal) is honored from the array's own type. The
        // `ScalarValue::try_from_array` fallback strips child-field metadata, which
        // would mis-decode raw-`Bytes` elements through the tagged codec.
        DataType::List(_) | DataType::LargeList(_) => {
            uni_store::storage::arrow_convert::arrow_to_value(arr.as_ref(), row, None)
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
        }
        // Fallback: use existing ScalarValue path for Struct, FixedSizeList,
        // Timestamp, Date32, and other complex types
        _ => {
            let scalar = ScalarValue::try_from_array(arr, row).map_err(|e| {
                datafusion::error::DataFusionError::Execution(format!(
                    "Cannot extract scalar from array at row {}: {}",
                    row, e
                ))
            })?;
            scalar_to_value(&scalar)
        }
    }
}

/// The raw bytes of `arr` at `row`, if it is a non-null `LargeBinary` value.
///
/// `LargeBinary` is the tagged-CypherValue encoding and the only arm of
/// [`get_value_from_array`] whose decode is expensive enough to be worth
/// avoiding; every other arm is a primitive read. `None` covers both "not that
/// type" and "null here", and either way the caller decodes.
fn large_binary_row(arr: &ArrayRef, row: usize) -> Option<&[u8]> {
    if !matches!(arr.data_type(), DataType::LargeBinary) {
        return None;
    }
    let typed = arr.as_any().downcast_ref::<LargeBinaryArray>()?;
    typed.is_valid(row).then(|| typed.value(row))
}

/// Convert DataFusion `ColumnarValue` arguments to `uni_common::Value` for UDF evaluation.
///
/// `arg_fields` is positional to `args` (DataFusion `ScalarFunctionArgs::arg_fields`) and
/// carries per-argument Arrow field metadata — notably the `uni_raw_bytes` marker that
/// distinguishes a raw `DataType::Bytes` column from a tagged CypherValue `LargeBinary`.
fn get_value_args_for_row(
    args: &[ColumnarValue],
    arg_fields: &[arrow::datatypes::FieldRef],
    row: usize,
) -> DFResult<Vec<Value>> {
    args.iter()
        .enumerate()
        .map(|(idx, arg)| match arg {
            ColumnarValue::Scalar(scalar) => scalar_to_value(scalar),
            ColumnarValue::Array(arr) => {
                get_value_from_array(arr, row, arg_fields.get(idx).map(|f| f.as_ref()))
            }
        })
        .collect()
}

/// Generic implementation for simple Cypher UDFs that process `uni_common::Value` arguments.
fn invoke_cypher_udf<F>(
    args: ScalarFunctionArgs,
    output_type: &DataType,
    f: F,
) -> DFResult<ColumnarValue>
where
    F: Fn(&[Value]) -> DFResult<Value>,
{
    let len = args
        .args
        .iter()
        .find_map(|arg| match arg {
            ColumnarValue::Array(arr) => Some(arr.len()),
            _ => None,
        })
        .unwrap_or(1);

    if len == 1
        && args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)))
    {
        let row_args = get_value_args_for_row(&args.args, &args.arg_fields, 0)?;
        let res = f(&row_args)?;
        if matches!(output_type, DataType::LargeBinary | DataType::List(_)) {
            // Encode through array path to match UDF's declared LargeBinary return type
            let arr = values_to_array(&[res], output_type)
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&arr, 0)?));
        }
        // For null results, return a typed null matching the UDF's declared return type
        if res.is_null() {
            let typed_null = ScalarValue::try_from(output_type).unwrap_or(ScalarValue::Utf8(None));
            return Ok(ColumnarValue::Scalar(typed_null));
        }
        return value_to_columnar(&res);
    }

    // An argument that does not vary across the batch is decoded once. A tagged
    // CypherValue is expensive to decode — a full msgpack walk, or a deep clone
    // of an interned list behind a process-global lock — and a constant list
    // argument, the shape `x IN <collected list>` produces, otherwise pays that
    // on every row. Measured at 96% of that predicate's cost (#229); the
    // membership scan it was attributed to is 4%.
    //
    // The decoded value stays in place in `row_args` across iterations rather
    // than being cloned back in, so this removes the per-row clone as well as
    // the per-row decode.
    // An argument is re-decoded only when its bytes differ from the row before.
    //
    // A tagged CypherValue is expensive to decode — a full msgpack walk, or a
    // deep clone of an interned list behind a process-global lock — and the
    // decoded value is a pure function of the bytes, so a run of equal rows
    // needs one decode. Measured on LDBC IC5, where `WHERE friend IN friends`
    // reads a list collected per forum: 1 808 724 per-row argument decodes cost
    // **218.2 s of the UDF's 220.5 s total** (#245), and rows arrive grouped by
    // forum, so the list changes about once every eleven rows.
    //
    // This subsumes the batch-constant case (a column constant across the batch
    // is a single run) without the O(rows) pre-pass that only that case could
    // use, and it catches the per-row-varying case that pre-pass could not.
    //
    // The decoded value stays in place in `row_args` rather than being cloned
    // back in, so a repeat costs one byte comparison and nothing else. Scalars
    // never vary and are decoded once, at row 0.
    let mut last_bytes: Vec<Option<Vec<u8>>> = vec![None; args.args.len()];

    let mut results = Vec::with_capacity(len);
    let mut row_args: Vec<Value> = Vec::new();
    for i in 0..len {
        if i == 0 {
            row_args = get_value_args_for_row(&args.args, &args.arg_fields, 0)?;
            for (idx, arg) in args.args.iter().enumerate() {
                if let ColumnarValue::Array(arr) = arg {
                    last_bytes[idx] = large_binary_row(arr, 0).map(<[u8]>::to_vec);
                }
            }
        } else {
            for (idx, arg) in args.args.iter().enumerate() {
                let ColumnarValue::Array(arr) = arg else {
                    // A scalar is the same on every row; row 0 already decoded it.
                    continue;
                };
                match large_binary_row(arr, i) {
                    Some(bytes) if last_bytes[idx].as_deref() == Some(bytes) => continue,
                    Some(bytes) => last_bytes[idx] = Some(bytes.to_vec()),
                    // A null row, or a column this memo does not cover, still
                    // overwrites `row_args[idx]` — so the remembered bytes must
                    // be cleared, or a later row repeating the pre-null value
                    // would skip the decode and inherit the `Null` left behind.
                    None => last_bytes[idx] = None,
                }
                row_args[idx] =
                    get_value_from_array(arr, i, args.arg_fields.get(idx).map(|f| f.as_ref()))?;
            }
        }
        results.push(f(&row_args)?);
    }

    let arr = values_to_array(&results, output_type)
        .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
    Ok(ColumnarValue::Array(arr))
}

/// Convert a scalar Arrow array (from Struct/List/LargeList/FixedSizeList) to `Value`.
/// Returns `Null` if the array is empty or the first element is null.
fn scalar_arr_to_value(arr: &dyn arrow::array::Array) -> DFResult<Value> {
    if arr.is_empty() || arr.is_null(0) {
        Ok(Value::Null)
    } else {
        // UDF outputs are CypherValue-encoded, no schema context needed
        uni_store::storage::arrow_convert::arrow_to_value(arr, 0, None)
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
    }
}

/// Resolve timezone offset from a timezone name at a given UTC nanosecond instant.
fn resolve_timezone_offset(tz_name: &str, nanos_utc: i64) -> i32 {
    if tz_name == "UTC" || tz_name == "Z" {
        return 0;
    }
    if let Ok(tz) = tz_name.parse::<chrono_tz::Tz>() {
        let dt = chrono::DateTime::from_timestamp_nanos(nanos_utc).with_timezone(&tz);
        dt.offset().fix().local_minus_utc()
    } else {
        0
    }
}

/// Convert a duration in microseconds to a Value::Temporal(Duration).
fn duration_micros_to_value(micros: i64) -> Value {
    let dur = crate::datetime::CypherDuration::from_micros(micros);
    Value::Temporal(uni_common::TemporalValue::Duration {
        months: dur.months,
        days: dur.days,
        nanos: dur.nanos,
    })
}

/// Convert a timestamp (as nanoseconds since epoch) with optional timezone to Value.
fn timestamp_nanos_to_value(nanos: i64, tz: Option<&Arc<str>>) -> DFResult<Value> {
    if let Some(tz_str) = tz {
        let offset = resolve_timezone_offset(tz_str.as_ref(), nanos);
        let tz_name = if tz_str.as_ref() == "UTC" {
            None
        } else {
            Some(tz_str.to_string())
        };
        Ok(Value::Temporal(uni_common::TemporalValue::DateTime {
            nanos_since_epoch: nanos,
            offset_seconds: offset,
            timezone_name: tz_name,
        }))
    } else {
        Ok(Value::Temporal(uni_common::TemporalValue::LocalDateTime {
            nanos_since_epoch: nanos,
        }))
    }
}

/// Convert a single `ScalarValue` to `uni_common::Value`.
pub fn scalar_to_value(scalar: &ScalarValue) -> DFResult<Value> {
    match scalar {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => {
            // Try to parse as JSON ONLY if it looks like a JSON object, array or quoted string.
            // This avoids misinterpreting unquoted strings that happen to be numbers/bools.
            if (s.starts_with('{') || s.starts_with('[') || s.starts_with('"'))
                && let Ok(obj) = serde_json::from_str::<serde_json::Value>(s)
            {
                return Ok(Value::from(obj));
            }
            Ok(Value::String(s.clone()))
        }
        ScalarValue::Binary(Some(b)) => {
            // A `Binary` value is a CRDT column cell (MessagePack), the same
            // reading `arrow_convert::arrow_to_value` gives it. Decoded through
            // the one validating decoder; a failure is an error, not `NULL`,
            // unless the query's `crdt_decode_mode` (`uni_crdt::read_mode`)
            // quarantines it, as `arrow_to_value` does.
            let decoded = uni_crdt::decode_stored(b.as_slice()).map_err(|e| {
                datafusion::error::DataFusionError::Execution(format!(
                    "CRDT MessagePack decode failed: {e}"
                ))
            })?;
            match decoded {
                uni_crdt::Decoded::Valid(crdt) => {
                    let json = serde_json::to_value(&*crdt).map_err(|e| {
                        datafusion::error::DataFusionError::Execution(e.to_string())
                    })?;
                    Ok(Value::from(json))
                }
                uni_crdt::Decoded::Quarantined { raw, .. } => {
                    Ok(raw.map_or(Value::Null, Value::from))
                }
            }
        }
        ScalarValue::LargeBinary(Some(b)) => {
            // LargeBinary contains CypherValue (MessagePack-tagged) binary encoding.
            // Try CypherValue decode first; UNWIND may produce JSON-encoded binary.
            if let Ok(val) = uni_common::cypher_value_codec::decode(b) {
                return Ok(val);
            }
            // Neither is an error, as for an array of them (`get_value_from_array`).
            serde_json::from_slice::<serde_json::Value>(b)
                .map(Value::from)
                .map_err(|e| {
                    datafusion::error::DataFusionError::Execution(format!(
                        "LargeBinary value decodes as neither a CypherValue nor JSON: {e}"
                    ))
                })
        }
        ScalarValue::Int64(Some(i)) => Ok(Value::Int(*i)),
        ScalarValue::Int32(Some(i)) => Ok(Value::Int(*i as i64)),
        ScalarValue::Float64(Some(f)) => {
            // NaN and Infinity are natively supported by uni_common::Value::Float
            Ok(Value::Float(*f))
        }
        ScalarValue::Boolean(Some(b)) => Ok(Value::Bool(*b)),
        ScalarValue::Struct(arr) => scalar_arr_to_value(arr.as_ref()),
        ScalarValue::List(arr) => scalar_arr_to_value(arr.as_ref()),
        ScalarValue::LargeList(arr) => scalar_arr_to_value(arr.as_ref()),
        ScalarValue::FixedSizeList(arr) => scalar_arr_to_value(arr.as_ref()),
        // Unsigned and smaller integer types
        // An engine `UInt64` is an identity: its bits, not a value (see `Value::from_id_bits`).
        ScalarValue::UInt64(Some(u)) => Ok(Value::from_id_bits(*u)),
        ScalarValue::UInt32(Some(u)) => Ok(Value::Int(*u as i64)),
        ScalarValue::UInt16(Some(u)) => Ok(Value::Int(*u as i64)),
        ScalarValue::UInt8(Some(u)) => Ok(Value::Int(*u as i64)),
        ScalarValue::Int16(Some(i)) => Ok(Value::Int(*i as i64)),
        ScalarValue::Int8(Some(i)) => Ok(Value::Int(*i as i64)),

        // Temporal types — convert to Value::Temporal
        ScalarValue::Date32(Some(days)) => Ok(Value::Temporal(uni_common::TemporalValue::Date {
            days_since_epoch: *days,
        })),
        ScalarValue::Date64(Some(millis)) => {
            let days = (*millis / 86_400_000) as i32;
            Ok(Value::Temporal(uni_common::TemporalValue::Date {
                days_since_epoch: days,
            }))
        }
        ScalarValue::TimestampNanosecond(Some(nanos), tz) => {
            timestamp_nanos_to_value(*nanos, tz.as_ref())
        }
        ScalarValue::TimestampMicrosecond(Some(micros), tz) => {
            timestamp_nanos_to_value(*micros * 1_000, tz.as_ref())
        }
        ScalarValue::TimestampMillisecond(Some(millis), tz) => {
            timestamp_nanos_to_value(*millis * 1_000_000, tz.as_ref())
        }
        ScalarValue::TimestampSecond(Some(secs), tz) => {
            timestamp_nanos_to_value(*secs * 1_000_000_000, tz.as_ref())
        }
        ScalarValue::Time64Nanosecond(Some(nanos)) => {
            Ok(Value::Temporal(uni_common::TemporalValue::LocalTime {
                nanos_since_midnight: *nanos,
            }))
        }
        ScalarValue::Time64Microsecond(Some(micros)) => {
            Ok(Value::Temporal(uni_common::TemporalValue::LocalTime {
                nanos_since_midnight: *micros * 1_000,
            }))
        }
        ScalarValue::IntervalMonthDayNano(Some(v)) => {
            Ok(Value::Temporal(uni_common::TemporalValue::Duration {
                months: v.months as i64,
                days: v.days as i64,
                nanos: v.nanoseconds,
            }))
        }
        ScalarValue::DurationMicrosecond(Some(micros)) => Ok(duration_micros_to_value(*micros)),
        ScalarValue::DurationMillisecond(Some(millis)) => {
            Ok(duration_micros_to_value(*millis * 1_000))
        }
        ScalarValue::DurationSecond(Some(secs)) => Ok(duration_micros_to_value(*secs * 1_000_000)),
        ScalarValue::DurationNanosecond(Some(nanos)) => {
            Ok(Value::Temporal(uni_common::TemporalValue::Duration {
                months: 0,
                days: 0,
                nanos: *nanos,
            }))
        }
        ScalarValue::Float32(Some(f)) => Ok(Value::Float(*f as f64)),

        // FixedSizeBinary(24) — BTIC temporal interval
        ScalarValue::FixedSizeBinary(24, Some(bytes)) => {
            match uni_btic::encode::decode_slice(bytes) {
                Ok(btic) => Ok(Value::Temporal(uni_common::TemporalValue::Btic {
                    lo: btic.lo(),
                    hi: btic.hi(),
                    meta: btic.meta(),
                })),
                Err(e) => Err(datafusion::error::DataFusionError::Execution(format!(
                    "BTIC decode error: {e}"
                ))),
            }
        }

        // All None variants for the above types
        ScalarValue::Null
        | ScalarValue::Utf8(None)
        | ScalarValue::LargeUtf8(None)
        | ScalarValue::LargeBinary(None)
        | ScalarValue::Binary(None)
        | ScalarValue::Int64(None)
        | ScalarValue::Int32(None)
        | ScalarValue::Int16(None)
        | ScalarValue::Int8(None)
        | ScalarValue::UInt64(None)
        | ScalarValue::UInt32(None)
        | ScalarValue::UInt16(None)
        | ScalarValue::UInt8(None)
        | ScalarValue::Float64(None)
        | ScalarValue::Float32(None)
        | ScalarValue::Boolean(None)
        | ScalarValue::Date32(None)
        | ScalarValue::Date64(None)
        | ScalarValue::TimestampMicrosecond(None, _)
        | ScalarValue::TimestampMillisecond(None, _)
        | ScalarValue::TimestampSecond(None, _)
        | ScalarValue::TimestampNanosecond(None, _)
        | ScalarValue::Time64Microsecond(None)
        | ScalarValue::Time64Nanosecond(None)
        | ScalarValue::DurationMicrosecond(None)
        | ScalarValue::DurationMillisecond(None)
        | ScalarValue::DurationSecond(None)
        | ScalarValue::DurationNanosecond(None)
        | ScalarValue::IntervalMonthDayNano(None)
        | ScalarValue::FixedSizeBinary(_, None) => Ok(Value::Null),
        other => Err(datafusion::error::DataFusionError::Execution(format!(
            "scalar_to_value(): unsupported scalar type {other:?}"
        ))),
    }
}

/// Convert a `uni_common::Value` result back to `ColumnarValue`.
fn value_to_columnar(val: &Value) -> DFResult<ColumnarValue> {
    let scalar = match val {
        Value::String(s) => ScalarValue::Utf8(Some(s.clone())),
        Value::Int(i) => ScalarValue::Int64(Some(*i)),
        Value::Float(f) => ScalarValue::Float64(Some(*f)),
        Value::Bool(b) => ScalarValue::Boolean(Some(*b)),
        Value::Null => ScalarValue::Utf8(None),
        Value::Temporal(tv) => {
            use uni_common::TemporalValue;
            match tv {
                TemporalValue::Date { days_since_epoch } => {
                    ScalarValue::Date32(Some(*days_since_epoch))
                }
                TemporalValue::LocalTime {
                    nanos_since_midnight,
                } => ScalarValue::Time64Nanosecond(Some(*nanos_since_midnight)),
                TemporalValue::Time {
                    nanos_since_midnight,
                    ..
                } => ScalarValue::Time64Nanosecond(Some(*nanos_since_midnight)),
                TemporalValue::LocalDateTime { nanos_since_epoch } => {
                    ScalarValue::TimestampNanosecond(Some(*nanos_since_epoch), None)
                }
                TemporalValue::DateTime {
                    nanos_since_epoch,
                    timezone_name,
                    ..
                } => {
                    let tz = timezone_name.as_deref().unwrap_or("UTC");
                    ScalarValue::TimestampNanosecond(Some(*nanos_since_epoch), Some(tz.into()))
                }
                TemporalValue::Duration {
                    months,
                    days,
                    nanos,
                } => ScalarValue::IntervalMonthDayNano(Some(
                    crate::datetime::to_interval(*months, *days, *nanos).map_err(|e| {
                        datafusion::error::DataFusionError::Execution(e.to_string())
                    })?,
                )),
                TemporalValue::Btic { lo, hi, meta } => {
                    let btic = uni_btic::Btic::new(*lo, *hi, *meta).map_err(|e| {
                        datafusion::error::DataFusionError::Execution(format!("invalid BTIC: {e}"))
                    })?;
                    let packed = uni_btic::encode::encode(&btic);
                    ScalarValue::FixedSizeBinary(24, Some(packed.to_vec()))
                }
            }
        }
        other => {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "value_to_columnar(): unsupported type {other:?}"
            )));
        }
    };
    Ok(ColumnarValue::Scalar(scalar))
}

// ============================================================================
// _has_null(list) -> Boolean
// Internal UDF to check if a list contains any nulls
// ============================================================================

cypher_scalar_udf! {
    create_has_null_udf => HasNullUdf,
    name: "_has_null",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::Boolean,
    invoke(args) {
    if args.args.len() != 1 {
        return Err(datafusion::error::DataFusionError::Execution(
            "_has_null(): requires 1 argument".to_string(),
        ));
    }

    /// Check if a list array element at index has any nulls
    fn check_list_nulls<T: arrow_array::OffsetSizeTrait>(
        arr: &arrow_array::GenericListArray<T>,
        idx: usize,
    ) -> bool {
        if arr.is_null(idx) || arr.is_empty() {
            false
        } else {
            arr.value(idx).null_count() > 0
        }
    }

    match &args.args[0] {
        ColumnarValue::Scalar(scalar) => {
            let has_null = match scalar {
                ScalarValue::List(arr) => arr
                    .as_any()
                    .downcast_ref::<arrow::array::ListArray>()
                    .map(|a| !a.is_empty() && a.value(0).null_count() > 0)
                    .unwrap_or(arr.null_count() > 0),
                ScalarValue::LargeList(arr) => arr.len() > 0 && arr.value(0).null_count() > 0,
                ScalarValue::FixedSizeList(arr) => {
                    arr.len() > 0 && arr.value(0).null_count() > 0
                }
                _ => false,
            };
            Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(has_null))))
        }
        ColumnarValue::Array(arr) => {
            use arrow_array::{LargeListArray, ListArray};

            let results: arrow::array::BooleanArray =
                if let Some(list_arr) = arr.as_any().downcast_ref::<ListArray>() {
                    (0..list_arr.len())
                        .map(|i| {
                            if list_arr.is_null(i) {
                                None
                            } else {
                                Some(check_list_nulls(list_arr, i))
                            }
                        })
                        .collect()
                } else if let Some(large) = arr.as_any().downcast_ref::<LargeListArray>() {
                    (0..large.len())
                        .map(|i| {
                            if large.is_null(i) {
                                None
                            } else {
                                Some(check_list_nulls(large, i))
                            }
                        })
                        .collect()
                } else {
                    return Err(datafusion::error::DataFusionError::Execution(
                        "_has_null(): requires list array".to_string(),
                    ));
                };
            Ok(ColumnarValue::Array(Arc::new(results)))
        }
    }
    }
}

// ============================================================================
// toInteger(x) -> Int64
// ============================================================================

cypher_scalar_udf! {
    create_to_integer_udf => ToIntegerUdf,
    name: "tointeger",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::Int64,
    invoke(args) {
    let output_type = DataType::Int64;
    invoke_cypher_udf(args, &output_type, |val_args| {
        if val_args.is_empty() {
            return Err(datafusion::error::DataFusionError::Execution(
                "tointeger(): requires 1 argument".to_string(),
            ));
        }

        eval_tointeger(&val_args[0]).map_err(to_datafusion_err)
    })
    }
}

// ============================================================================
// toFloat(x) -> Float64
// ============================================================================

cypher_scalar_udf! {
    create_to_float_udf => ToFloatUdf,
    name: "tofloat",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::Float64,
    invoke(args) {
    let output_type = DataType::Float64;
    invoke_cypher_udf(args, &output_type, |val_args| {
        if val_args.is_empty() {
            return Err(datafusion::error::DataFusionError::Execution(
                "tofloat(): requires 1 argument".to_string(),
            ));
        }

        let val = &val_args[0];
        match val {
            Value::Int(i) => Ok(Value::Float(*i as f64)),
            Value::Float(f) => Ok(Value::Float(*f)),
            Value::String(s) => {
                if let Ok(f) = s.parse::<f64>() {
                    Ok(Value::Float(f))
                } else {
                    Ok(Value::Null)
                }
            }
            Value::Null => Ok(Value::Null),
            other => Err(datafusion::error::DataFusionError::Execution(format!(
                "InvalidArgumentValue: tofloat(): cannot convert {} to float",
                cypher_type_name(other)
            ))),
        }
    })
    }
}

// ============================================================================
// toBoolean(x) -> Boolean
// ============================================================================

cypher_scalar_udf! {
    create_to_boolean_udf => ToBooleanUdf,
    name: "toboolean",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::Boolean,
    invoke(args) {
    let output_type = DataType::Boolean;
    invoke_cypher_udf(args, &output_type, |val_args| {
        if val_args.is_empty() {
            return Err(datafusion::error::DataFusionError::Execution(
                "toboolean(): requires 1 argument".to_string(),
            ));
        }

        eval_toboolean(&val_args[0]).map_err(to_datafusion_err)
    })
    }
}

// ============================================================================
// _cypher_sort_key(x) -> LargeBinary
// Order-preserving binary encoding for Cypher ORDER BY.
// Produces byte sequences where memcmp matches Cypher's orderability rules.
// ============================================================================

cypher_scalar_udf! {
    create_cypher_sort_key_udf => CypherSortKeyUdf,
    name: "_cypher_sort_key",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    if args.args.len() != 1 {
        return Err(datafusion::error::DataFusionError::Execution(
            "_cypher_sort_key(): requires 1 argument".to_string(),
        ));
    }

    let arg = &args.args[0];
    match arg {
        ColumnarValue::Scalar(s) => {
            let val = if s.is_null() {
                Value::Null
            } else {
                scalar_to_value(s)?
            };
            let key = encode_cypher_sort_key(&val);
            Ok(ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(key))))
        }
        ColumnarValue::Array(arr) => {
            let field = args.arg_fields.first().map(|f| f.as_ref());
            let mut keys: Vec<Option<Vec<u8>>> = Vec::with_capacity(arr.len());
            for i in 0..arr.len() {
                let val = if arr.is_null(i) {
                    Value::Null
                } else {
                    get_value_from_array(arr, i, field)?
                };
                keys.push(Some(encode_cypher_sort_key(&val)));
            }
            let array = LargeBinaryArray::from(
                keys.iter()
                    .map(|k| k.as_deref())
                    .collect::<Vec<Option<&[u8]>>>(),
            );
            Ok(ColumnarValue::Array(Arc::new(array)))
        }
    }
    }
}

// ============================================================================
// _cypher_join_key(x) -> LargeBinary
// Hash-join bucket key: equal Cypher values always share a key. Coarse by
// design, so the join must re-check the original equality (see `join_key`).
// ============================================================================

cypher_scalar_udf! {
    /// Build the `_cypher_join_key` UDF, the bucket key of a mixed-type equi-join.
    ///
    /// Every pair of values that compare equal maps to the same key; `null`
    /// maps to a null key, which joins nothing. Distinct values may collide,
    /// so a planner that keys a hash join on it must keep the original
    /// equality as a join filter.
    create_cypher_join_key_udf => CypherJoinKeyUdf,
    name: "_cypher_join_key",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    if args.args.len() != 1 {
        return Err(datafusion::error::DataFusionError::Execution(
            "_cypher_join_key(): requires 1 argument".to_string(),
        ));
    }

    match &args.args[0] {
        ColumnarValue::Scalar(s) => {
            let val = if s.is_null() {
                Value::Null
            } else {
                scalar_to_value(s)?
            };
            Ok(ColumnarValue::Scalar(ScalarValue::LargeBinary(
                encode_cypher_join_key(&val),
            )))
        }
        ColumnarValue::Array(arr) => {
            let field = args.arg_fields.first().map(|f| f.as_ref());
            let mut keys: Vec<Option<Vec<u8>>> = Vec::with_capacity(arr.len());
            for i in 0..arr.len() {
                keys.push(if arr.is_null(i) {
                    None
                } else {
                    encode_cypher_join_key(&get_value_from_array(arr, i, field)?)
                });
            }
            let array: LargeBinaryArray = keys.iter().map(|k| k.as_deref()).collect();
            Ok(ColumnarValue::Array(Arc::new(array)))
        }
    }
    }
}

// ============================================================================
// BTIC Scalar UDFs
// ============================================================================

/// A parameterized DataFusion scalar UDF for all BTIC functions.
///
/// Delegates to `eval_btic_function` from `expr_eval.rs` via `invoke_cypher_udf`,
/// supporting both scalar and columnar execution paths.
#[derive(Debug)]
struct BticScalarUdf {
    name: String,
    signature: Signature,
    return_type: DataType,
}

impl BticScalarUdf {
    fn new(name: &str, num_args: usize, return_type: DataType) -> Self {
        Self {
            name: name.to_string(),
            signature: Signature::new(TypeSignature::Any(num_args), Volatility::Immutable),
            return_type,
        }
    }
}

impl_udf_eq_hash!(BticScalarUdf);

impl ScalarUDFImpl for BticScalarUdf {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(self.return_type.clone())
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let fname = self.name.to_uppercase();
        let rt = self.return_type.clone();
        invoke_cypher_udf(args, &rt, |val_args| {
            crate::expr_eval::eval_btic_function(&fname, val_args)
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
        })
    }
}

/// `crdt_values(register)`: every concurrent value of a register CRDT, as a
/// list (see `expr_eval::eval_crdt_values`).
#[derive(Debug)]
struct CrdtValuesUdf {
    signature: Signature,
}

impl CrdtValuesUdf {
    fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(CrdtValuesUdf);

impl ScalarUDFImpl for CrdtValuesUdf {
    fn name(&self) -> &str {
        "crdt_values"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        invoke_cypher_udf(args, &DataType::LargeBinary, |val_args| {
            crate::expr_eval::eval_crdt_values(val_args)
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
        })
    }
}

/// Register all BTIC scalar UDFs with the session context.
fn register_btic_scalar_udfs(ctx: &SessionContext) -> DFResult<()> {
    // 1-arg accessors returning LargeBinary (temporal values encoded as CypherValue)
    for name in &["btic_lo", "btic_hi"] {
        ctx.register_udf(ScalarUDF::new_from_impl(BticScalarUdf::new(
            name,
            1,
            DataType::LargeBinary,
        )));
    }
    // 1-arg accessor returning Int64
    ctx.register_udf(ScalarUDF::new_from_impl(BticScalarUdf::new(
        "btic_duration",
        1,
        DataType::Int64,
    )));
    // 1-arg boolean accessors
    for name in &["btic_is_instant", "btic_is_unbounded", "btic_is_finite"] {
        ctx.register_udf(ScalarUDF::new_from_impl(BticScalarUdf::new(
            name,
            1,
            DataType::Boolean,
        )));
    }
    // 1-arg string accessors (granularity/certainty names)
    for name in &[
        "btic_granularity",
        "btic_lo_granularity",
        "btic_hi_granularity",
        "btic_certainty",
        "btic_lo_certainty",
        "btic_hi_certainty",
    ] {
        ctx.register_udf(ScalarUDF::new_from_impl(BticScalarUdf::new(
            name,
            1,
            DataType::Utf8,
        )));
    }
    // 2-arg boolean predicates
    for name in &[
        "btic_contains_point",
        "btic_overlaps",
        "btic_contains",
        "btic_before",
        "btic_after",
        "btic_meets",
        "btic_adjacent",
        "btic_disjoint",
        "btic_equals",
        "btic_starts",
        "btic_during",
        "btic_finishes",
    ] {
        ctx.register_udf(ScalarUDF::new_from_impl(BticScalarUdf::new(
            name,
            2,
            DataType::Boolean,
        )));
    }
    // 2-arg set operations returning LargeBinary (BTIC value as CypherValue)
    for name in &["btic_intersection", "btic_span", "btic_gap"] {
        ctx.register_udf(ScalarUDF::new_from_impl(BticScalarUdf::new(
            name,
            2,
            DataType::LargeBinary,
        )));
    }
    Ok(())
}

// ============================================================================
// BTIC Aggregation UDAFs
// ============================================================================

/// UDAF for `btic_min` and `btic_max` — returns earliest/latest interval in total order.
#[derive(Debug, Clone)]
struct BticMinMaxUdaf {
    name: String,
    signature: Signature,
    is_max: bool,
}

impl BticMinMaxUdaf {
    fn new(is_max: bool) -> Self {
        Self {
            name: (if is_max { "btic_max" } else { "btic_min" }).to_string(),
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
            is_max,
        }
    }
}

impl_udf_eq_hash!(BticMinMaxUdaf);

impl AggregateUDFImpl for BticMinMaxUdaf {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn accumulator(
        &self,
        _acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> DFResult<Box<dyn DfAccumulator>> {
        Ok(Box::new(BticMinMaxAccumulator {
            current: None,
            is_max: self.is_max,
        }))
    }
    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> DFResult<Vec<Arc<arrow::datatypes::Field>>> {
        Ok(vec![Arc::new(arrow::datatypes::Field::new(
            args.name,
            DataType::LargeBinary,
            true,
        ))])
    }
}

#[derive(Debug)]
struct BticMinMaxAccumulator {
    current: Option<uni_btic::Btic>,
    is_max: bool,
}

impl DfAccumulator for BticMinMaxAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        let arr = &values[0];
        for i in 0..arr.len() {
            if arr.is_null(i) {
                continue;
            }
            let Some(btic) = decode_btic_from_array(arr, i)? else {
                continue;
            };
            self.current = Some(match self.current.take() {
                None => btic,
                Some(cur) => {
                    if (self.is_max && btic > cur) || (!self.is_max && btic < cur) {
                        btic
                    } else {
                        cur
                    }
                }
            });
        }
        Ok(())
    }
    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        Ok(btic_to_scalar_value(self.current.as_ref()))
    }
    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        self.update_batch(states)
    }
}

/// UDAF for `btic_span_agg` — bounding interval across all values.
#[derive(Debug, Clone)]
struct BticSpanAggUdaf {
    signature: Signature,
}

impl BticSpanAggUdaf {
    fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(BticSpanAggUdaf);

impl AggregateUDFImpl for BticSpanAggUdaf {
    fn name(&self) -> &str {
        "btic_span_agg"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn accumulator(
        &self,
        _acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> DFResult<Box<dyn DfAccumulator>> {
        Ok(Box::new(BticSpanAggAccumulator { current: None }))
    }
    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> DFResult<Vec<Arc<arrow::datatypes::Field>>> {
        Ok(vec![Arc::new(arrow::datatypes::Field::new(
            args.name,
            DataType::LargeBinary,
            true,
        ))])
    }
}

#[derive(Debug)]
struct BticSpanAggAccumulator {
    current: Option<uni_btic::Btic>,
}

impl DfAccumulator for BticSpanAggAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        let arr = &values[0];
        for i in 0..arr.len() {
            if arr.is_null(i) {
                continue;
            }
            let Some(btic) = decode_btic_from_array(arr, i)? else {
                continue;
            };
            self.current = Some(match self.current.take() {
                None => btic,
                Some(cur) => uni_btic::set_ops::span(&cur, &btic),
            });
        }
        Ok(())
    }
    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        Ok(btic_to_scalar_value(self.current.as_ref()))
    }
    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        self.update_batch(states)
    }
}

/// UDAF for `btic_count_at(collection, point)` — count intervals containing a point.
#[derive(Debug, Clone)]
struct BticCountAtUdaf {
    signature: Signature,
}

impl BticCountAtUdaf {
    fn new() -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(BticCountAtUdaf);

impl AggregateUDFImpl for BticCountAtUdaf {
    fn name(&self) -> &str {
        "btic_count_at"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Int64)
    }
    fn accumulator(
        &self,
        _acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> DFResult<Box<dyn DfAccumulator>> {
        Ok(Box::new(BticCountAtAccumulator { count: 0 }))
    }
    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> DFResult<Vec<Arc<arrow::datatypes::Field>>> {
        Ok(vec![Arc::new(arrow::datatypes::Field::new(
            args.name,
            DataType::Int64,
            true,
        ))])
    }
}

#[derive(Debug)]
struct BticCountAtAccumulator {
    count: i64,
}

impl DfAccumulator for BticCountAtAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        if values.len() < 2 {
            return Ok(());
        }
        let btic_arr = &values[0];
        let point_arr = &values[1];

        for i in 0..btic_arr.len() {
            if btic_arr.is_null(i) || point_arr.is_null(i) {
                continue;
            }
            let Some(btic) = decode_btic_from_array(btic_arr, i)? else {
                continue;
            };

            // Extract point as ms from the second column
            let point_ms = if let Some(int_arr) = point_arr.as_any().downcast_ref::<Int64Array>() {
                int_arr.value(i)
            } else if let Some(lb) = point_arr.as_any().downcast_ref::<LargeBinaryArray>() {
                let val = scalar_binary_to_value(lb.value(i))?;
                match &val {
                    Value::Int(ms) => *ms,
                    Value::Temporal(uni_common::TemporalValue::DateTime {
                        nanos_since_epoch,
                        ..
                    }) => nanos_since_epoch / 1_000_000,
                    _ => continue,
                }
            } else {
                continue;
            };

            if uni_btic::predicates::contains_point(&btic, point_ms) {
                self.count += 1;
            }
        }
        Ok(())
    }
    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        Ok(ScalarValue::Int64(Some(self.count)))
    }
    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Int64(Some(self.count))])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        let arr = &states[0];
        if let Some(int_arr) = arr.as_any().downcast_ref::<Int64Array>() {
            for i in 0..int_arr.len() {
                if !int_arr.is_null(i) {
                    self.count += int_arr.value(i);
                }
            }
        }
        Ok(())
    }
}

/// Encode an optional `Btic` as a `ScalarValue::LargeBinary` via CypherValue codec.
fn btic_to_scalar_value(btic: Option<&uni_btic::Btic>) -> ScalarValue {
    match btic {
        None => ScalarValue::LargeBinary(None),
        Some(b) => {
            let val = Value::Temporal(uni_common::TemporalValue::Btic {
                lo: b.lo(),
                hi: b.hi(),
                meta: b.meta(),
            });
            ScalarValue::LargeBinary(Some(uni_common::cypher_value_codec::encode(&val)))
        }
    }
}

/// Decode a BTIC value from an Arrow array at the given row.
fn decode_btic_from_array(arr: &ArrayRef, row: usize) -> DFResult<Option<uni_btic::Btic>> {
    // Try FixedSizeBinary(24) first (native BTIC storage)
    if let Some(fsb) = arr.as_any().downcast_ref::<FixedSizeBinaryArray>() {
        let bytes = fsb.value(row);
        return uni_btic::encode::decode_slice(bytes)
            .map(Some)
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()));
    }
    // Try LargeBinary (CypherValue encoded)
    if let Some(lb) = arr.as_any().downcast_ref::<LargeBinaryArray>() {
        let val = scalar_binary_to_value(lb.value(row))?;
        if let Value::Temporal(uni_common::TemporalValue::Btic { lo, hi, meta }) = val {
            return uni_btic::Btic::new(lo, hi, meta)
                .map(Some)
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()));
        }
        return Ok(None);
    }
    Ok(None)
}

pub fn create_btic_min_udaf() -> AggregateUDF {
    AggregateUDF::from(BticMinMaxUdaf::new(false))
}

pub fn create_btic_max_udaf() -> AggregateUDF {
    AggregateUDF::from(BticMinMaxUdaf::new(true))
}

pub fn create_btic_span_agg_udaf() -> AggregateUDF {
    AggregateUDF::from(BticSpanAggUdaf::new())
}

pub fn create_btic_count_at_udaf() -> AggregateUDF {
    AggregateUDF::from(BticCountAtUdaf::new())
}

// ============================================================================
// String Matching UDFs (_cypher_starts_with, etc.)
// ============================================================================

pub fn invoke_cypher_string_op<F>(
    args: &ScalarFunctionArgs,
    name: &str,
    op: F,
) -> DFResult<ColumnarValue>
where
    F: Fn(&str, &str) -> bool,
{
    use arrow_array::{BooleanArray, LargeBinaryArray, LargeStringArray, StringArray};
    use datafusion::common::ScalarValue;
    use datafusion::error::DataFusionError;

    if args.args.len() != 2 {
        return Err(DataFusionError::Execution(format!(
            "{}(): requires exactly 2 arguments",
            name
        )));
    }

    let left = &args.args[0];
    let right = &args.args[1];

    // Helper to extract string from scalar (including CypherValue-encoded)
    let extract_string = |scalar: &ScalarValue| -> Option<String> {
        match scalar {
            ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => Some(s.clone()),
            ScalarValue::LargeBinary(Some(bytes)) => {
                // Decode CypherValue and extract string if present
                match uni_common::cypher_value_codec::decode(bytes) {
                    Ok(uni_common::Value::String(s)) => Some(s),
                    _ => None,
                }
            }
            ScalarValue::Utf8(None)
            | ScalarValue::LargeUtf8(None)
            | ScalarValue::LargeBinary(None)
            | ScalarValue::Null => None,
            _ => None,
        }
    };

    match (left, right) {
        (ColumnarValue::Scalar(l_scalar), ColumnarValue::Scalar(r_scalar)) => {
            let l_str = extract_string(l_scalar);
            let r_str = extract_string(r_scalar);

            match (l_str, r_str) {
                (Some(l), Some(r)) => Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(op(
                    &l, &r,
                ))))),
                _ => Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None))),
            }
        }
        (ColumnarValue::Array(l_arr), ColumnarValue::Scalar(r_scalar)) => {
            // Check right scalar first (extract string, including from CypherValue)
            let r_val = extract_string(r_scalar);

            if r_val.is_none() {
                // If rhs is null or non-string, result is all null
                let nulls = arrow_array::new_null_array(&DataType::Boolean, l_arr.len());
                return Ok(ColumnarValue::Array(nulls));
            }
            let pattern = r_val.unwrap();

            // Handle left array
            let result_array = if let Some(arr) = l_arr.as_any().downcast_ref::<StringArray>() {
                arr.iter()
                    .map(|opt_s| opt_s.map(|s| op(s, &pattern)))
                    .collect::<BooleanArray>()
            } else if let Some(arr) = l_arr.as_any().downcast_ref::<LargeStringArray>() {
                arr.iter()
                    .map(|opt_s| opt_s.map(|s| op(s, &pattern)))
                    .collect::<BooleanArray>()
            } else if let Some(arr) = l_arr.as_any().downcast_ref::<LargeBinaryArray>() {
                // CypherValue-encoded array - decode each element
                arr.iter()
                    .map(|opt_bytes| {
                        opt_bytes.and_then(|bytes| {
                            match uni_common::cypher_value_codec::decode(bytes) {
                                Ok(uni_common::Value::String(s)) => Some(op(&s, &pattern)),
                                _ => None,
                            }
                        })
                    })
                    .collect::<BooleanArray>()
            } else {
                // Left array is not string -> return nulls
                arrow_array::new_null_array(&DataType::Boolean, l_arr.len())
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .clone()
            };

            Ok(ColumnarValue::Array(Arc::new(result_array)))
        }
        (ColumnarValue::Scalar(l_scalar), ColumnarValue::Array(r_arr)) => {
            // Check left scalar first (extract string, including from CypherValue)
            let l_val = extract_string(l_scalar);

            if l_val.is_none() {
                let nulls = arrow_array::new_null_array(&DataType::Boolean, r_arr.len());
                return Ok(ColumnarValue::Array(nulls));
            }
            let target = l_val.unwrap();

            let result_array = if let Some(arr) = r_arr.as_any().downcast_ref::<StringArray>() {
                arr.iter()
                    .map(|opt_s| opt_s.map(|s| op(&target, s)))
                    .collect::<BooleanArray>()
            } else if let Some(arr) = r_arr.as_any().downcast_ref::<LargeStringArray>() {
                arr.iter()
                    .map(|opt_s| opt_s.map(|s| op(&target, s)))
                    .collect::<BooleanArray>()
            } else if let Some(arr) = r_arr.as_any().downcast_ref::<LargeBinaryArray>() {
                // CypherValue-encoded array - decode each element
                arr.iter()
                    .map(|opt_bytes| {
                        opt_bytes.and_then(|bytes| {
                            match uni_common::cypher_value_codec::decode(bytes) {
                                Ok(uni_common::Value::String(s)) => Some(op(&target, &s)),
                                _ => None,
                            }
                        })
                    })
                    .collect::<BooleanArray>()
            } else {
                // Right array is not string -> return nulls
                arrow_array::new_null_array(&DataType::Boolean, r_arr.len())
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap()
                    .clone()
            };

            Ok(ColumnarValue::Array(Arc::new(result_array)))
        }
        (ColumnarValue::Array(l_arr), ColumnarValue::Array(r_arr)) => {
            // Both arrays.
            if l_arr.len() != r_arr.len() {
                return Err(DataFusionError::Execution(format!(
                    "{}(): array lengths must match",
                    name
                )));
            }

            // Helper to extract string from each row (handles Utf8, LargeUtf8, and LargeBinary/CypherValue)
            let extract_string_at = |arr: &dyn Array, idx: usize| -> Option<String> {
                if let Some(str_arr) = arr.as_any().downcast_ref::<StringArray>() {
                    if str_arr.is_null(idx) {
                        return None;
                    }
                    str_arr.value(idx).to_string().into()
                } else if let Some(str_arr) = arr.as_any().downcast_ref::<LargeStringArray>() {
                    if str_arr.is_null(idx) {
                        return None;
                    }
                    str_arr.value(idx).to_string().into()
                } else if let Some(bin_arr) = arr.as_any().downcast_ref::<LargeBinaryArray>() {
                    if bin_arr.is_null(idx) {
                        return None;
                    }
                    let bytes = bin_arr.value(idx);
                    match uni_common::cypher_value_codec::decode(bytes) {
                        Ok(uni_common::Value::String(s)) => Some(s),
                        _ => None,
                    }
                } else {
                    None
                }
            };

            let result: BooleanArray = (0..l_arr.len())
                .map(|idx| {
                    match (
                        extract_string_at(l_arr.as_ref(), idx),
                        extract_string_at(r_arr.as_ref(), idx),
                    ) {
                        (Some(l_str), Some(r_str)) => Some(op(&l_str, &r_str)),
                        _ => None,
                    }
                })
                .collect();

            Ok(ColumnarValue::Array(Arc::new(result)))
        }
    }
}

macro_rules! define_string_op_udf {
    ($struct_name:ident, $udf_name:literal, $op:expr) => {
        #[derive(Debug)]
        struct $struct_name {
            signature: Signature,
        }

        impl $struct_name {
            fn new() -> Self {
                Self {
                    // Accepts any types, handles type checking at runtime
                    signature: Signature::any(2, Volatility::Immutable),
                }
            }
        }

        impl_udf_eq_hash!($struct_name);

        impl ScalarUDFImpl for $struct_name {
            fn name(&self) -> &str {
                $udf_name
            }
            fn signature(&self) -> &Signature {
                &self.signature
            }
            fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
                Ok(DataType::Boolean)
            }

            fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
                invoke_cypher_string_op(&args, $udf_name, $op)
            }
        }
    };
}

define_string_op_udf!(CypherStartsWithUdf, "_cypher_starts_with", |s, p| s
    .starts_with(p));
define_string_op_udf!(CypherEndsWithUdf, "_cypher_ends_with", |s, p| s
    .ends_with(p));
define_string_op_udf!(CypherContainsUdf, "_cypher_contains", |s, p| s.contains(p));

pub fn create_cypher_starts_with_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherStartsWithUdf::new())
}
pub fn create_cypher_ends_with_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherEndsWithUdf::new())
}
pub fn create_cypher_contains_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherContainsUdf::new())
}

pub fn create_cypher_equal_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherCompareUdf::new("_cypher_equal", BinaryOp::Eq))
}
pub fn create_cypher_not_equal_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherCompareUdf::new("_cypher_not_equal", BinaryOp::NotEq))
}
pub fn create_cypher_lt_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherCompareUdf::new("_cypher_lt", BinaryOp::Lt))
}
pub fn create_cypher_lt_eq_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherCompareUdf::new("_cypher_lt_eq", BinaryOp::LtEq))
}
pub fn create_cypher_gt_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherCompareUdf::new("_cypher_gt", BinaryOp::Gt))
}
pub fn create_cypher_gt_eq_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherCompareUdf::new("_cypher_gt_eq", BinaryOp::GtEq))
}

/// Apply a comparison operator to an `Ordering` result.
#[expect(clippy::match_like_matches_macro)]
fn apply_comparison_op(ord: std::cmp::Ordering, op: &BinaryOp) -> bool {
    use std::cmp::Ordering;
    match (ord, op) {
        (Ordering::Less, BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::NotEq) => true,
        (Ordering::Equal, BinaryOp::Eq | BinaryOp::LtEq | BinaryOp::GtEq) => true,
        (Ordering::Greater, BinaryOp::Gt | BinaryOp::GtEq | BinaryOp::NotEq) => true,
        _ => false,
    }
}

/// Decode CypherValue bytes as f64 (works for both TAG_INT and TAG_FLOAT).
fn cv_bytes_as_f64(bytes: &[u8]) -> Option<f64> {
    use uni_common::cypher_value_codec::{TAG_FLOAT, TAG_INT, decode_float, decode_int, peek_tag};
    // `decode_int` / `decode_float` now distinguish a wrong tag (`Ok(None)`)
    // from a corrupt payload (`Err`). Both bail the fast path here; the caller
    // then falls back to the slow path, which re-decodes through the
    // `Result`-returning `decode` and surfaces the corruption as an error
    // instead of guessing at a value.
    match peek_tag(bytes)? {
        TAG_INT => decode_int(bytes).ok().flatten().map(|i| i as f64),
        TAG_FLOAT => decode_float(bytes).ok().flatten(),
        _ => None,
    }
}

/// Decode CypherValue bytes as a number, keeping an integer an integer.
///
/// `None` for anything that is not a well-formed `TAG_INT` or `TAG_FLOAT`;
/// the caller falls back to the slow path, as for [`cv_bytes_as_f64`].
fn cv_bytes_as_number(bytes: &[u8]) -> Option<Value> {
    use uni_common::cypher_value_codec::{TAG_FLOAT, TAG_INT, decode_float, decode_int, peek_tag};
    match peek_tag(bytes)? {
        TAG_INT => decode_int(bytes).ok().flatten().map(Value::Int),
        TAG_FLOAT => decode_float(bytes).ok().flatten().map(Value::Float),
        _ => None,
    }
}

/// `lhs op rhs` for two numbers, by exact value: an integer is never widened
/// to `f64`, which rounds above 2^53. NaN is false under every operator but
/// `<>`.
fn compare_numbers(lhs: &Value, rhs: &Value, op: &BinaryOp) -> Option<bool> {
    match crate::expr_eval::cypher_numeric_cmp(lhs, rhs)? {
        Some(ord) => Some(apply_comparison_op(ord, op)),
        None => Some(matches!(op, BinaryOp::NotEq)),
    }
}

/// Compare CypherValue bytes against an f64, returning the boolean comparison result.
/// Returns `None` for null/incomparable types (caller should emit null).
fn compare_cv_numeric(bytes: &[u8], rhs: f64, op: &BinaryOp) -> Option<bool> {
    compare_numbers(&cv_bytes_as_number(bytes)?, &Value::Float(rhs), op)
}

/// Compare a CypherValue-encoded LHS against an exact `i64` RHS.
///
/// The RHS stays an `i64`: passing `rhs as f64` would round values above 2^53
/// before the compare. An int LHS compares as `i64`, a float LHS exactly
/// against the integer.
fn compare_cv_vs_i64(bytes: &[u8], rhs: i64, op: &BinaryOp) -> Option<bool> {
    compare_numbers(&cv_bytes_as_number(bytes)?, &Value::Int(rhs), op)
}

/// Fast-path comparison for LargeBinary (CypherValue) vs native Arrow types.
///
/// Returns `Some(ColumnarValue)` if fast path succeeded, `None` to fallback to slow path.
fn try_fast_compare(
    lhs: &ColumnarValue,
    rhs: &ColumnarValue,
    op: &BinaryOp,
) -> Option<ColumnarValue> {
    use arrow_array::builder::BooleanBuilder;
    use uni_common::cypher_value_codec::{
        TAG_INT, TAG_NULL, TAG_STRING, decode_int, decode_string, peek_tag,
    };

    let (lhs_arr, rhs_arr) = match (lhs, rhs) {
        (ColumnarValue::Array(l), ColumnarValue::Array(r)) => (l, r),
        _ => return None,
    };

    // All fast paths require LHS to be LargeBinary
    if !matches!(lhs_arr.data_type(), DataType::LargeBinary) {
        return None;
    }

    let lb_arr = lhs_arr.as_any().downcast_ref::<LargeBinaryArray>()?;

    match rhs_arr.data_type() {
        // LargeBinary vs Int64
        DataType::Int64 => {
            let int_arr = rhs_arr.as_any().downcast_ref::<Int64Array>()?;
            let mut builder = BooleanBuilder::with_capacity(lb_arr.len());
            for i in 0..lb_arr.len() {
                if lb_arr.is_null(i) || int_arr.is_null(i) {
                    builder.append_null();
                } else {
                    // Pass the exact i64 (not `as f64`) so an int-vs-int compare
                    // above 2^53 stays exact. (finding uni-query-functions[14])
                    match compare_cv_vs_i64(lb_arr.value(i), int_arr.value(i), op) {
                        Some(result) => builder.append_value(result),
                        None => builder.append_null(),
                    }
                }
            }
            Some(ColumnarValue::Array(Arc::new(builder.finish())))
        }

        // LargeBinary vs Float64
        DataType::Float64 => {
            let float_arr = rhs_arr.as_any().downcast_ref::<Float64Array>()?;
            let mut builder = BooleanBuilder::with_capacity(lb_arr.len());
            for i in 0..lb_arr.len() {
                if lb_arr.is_null(i) || float_arr.is_null(i) {
                    builder.append_null();
                } else {
                    match compare_cv_numeric(lb_arr.value(i), float_arr.value(i), op) {
                        Some(result) => builder.append_value(result),
                        None => builder.append_null(),
                    }
                }
            }
            Some(ColumnarValue::Array(Arc::new(builder.finish())))
        }

        // LargeBinary vs String (Utf8 or LargeUtf8)
        DataType::Utf8 | DataType::LargeUtf8 => {
            let mut builder = BooleanBuilder::with_capacity(lb_arr.len());
            for i in 0..lb_arr.len() {
                if lb_arr.is_null(i) || rhs_arr.is_null(i) {
                    builder.append_null();
                } else {
                    let bytes = lb_arr.value(i);
                    let rhs_str = if matches!(rhs_arr.data_type(), DataType::Utf8) {
                        rhs_arr.as_any().downcast_ref::<StringArray>()?.value(i)
                    } else {
                        rhs_arr
                            .as_any()
                            .downcast_ref::<LargeStringArray>()?
                            .value(i)
                    };
                    match peek_tag(bytes) {
                        Some(TAG_STRING) => match decode_string(bytes) {
                            Ok(Some(lhs_str)) => builder.append_value(apply_comparison_op(
                                lhs_str.as_str().cmp(rhs_str),
                                op,
                            )),
                            Ok(None) => builder.append_null(),
                            // Corrupt payload under a matching tag: abandon the
                            // whole fast path so the slow path can report it,
                            // rather than nulling this one row.
                            Err(_) => return None,
                        },
                        _ => builder.append_null(),
                    }
                }
            }
            Some(ColumnarValue::Array(Arc::new(builder.finish())))
        }

        // LargeBinary vs LargeBinary
        DataType::LargeBinary => {
            let rhs_lb = rhs_arr.as_any().downcast_ref::<LargeBinaryArray>()?;
            let mut builder = BooleanBuilder::with_capacity(lb_arr.len());
            for i in 0..lb_arr.len() {
                if lb_arr.is_null(i) || rhs_lb.is_null(i) {
                    builder.append_null();
                } else {
                    let lhs_bytes = lb_arr.value(i);
                    let rhs_bytes = rhs_lb.value(i);
                    let lhs_tag = peek_tag(lhs_bytes);
                    let rhs_tag = peek_tag(rhs_bytes);

                    // Null propagation
                    if lhs_tag == Some(TAG_NULL) || rhs_tag == Some(TAG_NULL) {
                        builder.append_null();
                        continue;
                    }

                    // Int vs Int: exact integer comparison
                    if lhs_tag == Some(TAG_INT) && rhs_tag == Some(TAG_INT) {
                        match (decode_int(lhs_bytes), decode_int(rhs_bytes)) {
                            (Ok(Some(l)), Ok(Some(r))) => {
                                builder.append_value(apply_comparison_op(l.cmp(&r), op));
                            }
                            // See above: corruption abandons the fast path.
                            (Err(_), _) | (_, Err(_)) => return None,
                            _ => builder.append_null(),
                        }
                        continue;
                    }

                    // String vs String
                    if lhs_tag == Some(TAG_STRING) && rhs_tag == Some(TAG_STRING) {
                        match (decode_string(lhs_bytes), decode_string(rhs_bytes)) {
                            (Ok(Some(l)), Ok(Some(r))) => {
                                builder.append_value(apply_comparison_op(l.cmp(&r), op));
                            }
                            (Err(_), _) | (_, Err(_)) => return None,
                            _ => builder.append_null(),
                        }
                        continue;
                    }

                    // Numeric (mixed int/float): compared by exact value.
                    if let (Some(l), Some(r)) =
                        (cv_bytes_as_number(lhs_bytes), cv_bytes_as_number(rhs_bytes))
                    {
                        match compare_numbers(&l, &r, op) {
                            Some(result) => builder.append_value(result),
                            None => builder.append_null(),
                        }
                    } else {
                        // Complex types (lists, maps, temporals, nodes, edges, etc.)
                        // can't be compared in the fast path — fall back to slow path
                        // which fully decodes CypherValue to Value for comparison.
                        return None;
                    }
                }
            }
            Some(ColumnarValue::Array(Arc::new(builder.finish())))
        }

        _ => None, // Fallback to slow path
    }
}

#[derive(Debug)]
struct CypherCompareUdf {
    name: String,
    op: BinaryOp,
    signature: Signature,
}

impl CypherCompareUdf {
    fn new(name: &str, op: BinaryOp) -> Self {
        Self {
            name: name.to_string(),
            op,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl PartialEq for CypherCompareUdf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for CypherCompareUdf {}

impl std::hash::Hash for CypherCompareUdf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl ScalarUDFImpl for CypherCompareUdf {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "{}(): requires 2 arguments",
                self.name
            )));
        }

        // Try fast path first
        if let Some(result) = try_fast_compare(&args.args[0], &args.args[1], &self.op) {
            return Ok(result);
        }

        // Fallback to slow path
        let output_type = DataType::Boolean;
        invoke_cypher_udf(args, &output_type, |val_args| {
            crate::expr_eval::eval_binary_op(&val_args[0], &self.op, &val_args[1])
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
        })
    }
}

// ============================================================================
// _cypher_add, _cypher_sub, _cypher_mul, _cypher_div, _cypher_mod:
// CypherValue-encoded arithmetic operators for mixed-type operations
// ============================================================================

pub fn create_cypher_add_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherArithmeticUdf::new("_cypher_add", BinaryOp::Add))
}
pub fn create_cypher_sub_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherArithmeticUdf::new("_cypher_sub", BinaryOp::Sub))
}
pub fn create_cypher_mul_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherArithmeticUdf::new("_cypher_mul", BinaryOp::Mul))
}
pub fn create_cypher_div_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherArithmeticUdf::new("_cypher_div", BinaryOp::Div))
}
pub fn create_cypher_mod_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherArithmeticUdf::new("_cypher_mod", BinaryOp::Mod))
}

/// Cypher-aware `abs()` that preserves integer/float type through cv_encoded values.
pub fn create_cypher_abs_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherAbsUdf::new())
}

/// Wrap a DataFusion expression with `_cypher_abs()` UDF.
pub fn cypher_abs_expr(arg: datafusion::logical_expr::Expr) -> datafusion::logical_expr::Expr {
    datafusion::logical_expr::Expr::ScalarFunction(
        datafusion::logical_expr::expr::ScalarFunction::new_udf(
            Arc::new(create_cypher_abs_udf()),
            vec![arg],
        ),
    )
}

#[derive(Debug)]
struct CypherAbsUdf {
    signature: Signature,
}

impl CypherAbsUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(CypherAbsUdf);

impl ScalarUDFImpl for CypherAbsUdf {
    fn name(&self) -> &str {
        "_cypher_abs"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() != 1 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_abs requires exactly 1 argument".into(),
            ));
        }
        invoke_cypher_udf(args, &DataType::LargeBinary, |val_args| {
            match &val_args[0] {
                Value::Int(i) => i.checked_abs().map(Value::Int).ok_or_else(|| {
                    datafusion::error::DataFusionError::Execution(
                        "integer overflow in abs()".into(),
                    )
                }),
                Value::Float(f) => Ok(Value::Float(f.abs())),
                Value::Null => Ok(Value::Null),
                other => Err(datafusion::error::DataFusionError::Execution(format!(
                    "abs() requires a numeric argument, got {other:?}"
                ))),
            }
        })
    }
}

/// Apply a checked integer arithmetic operator, returning the `i64` result.
///
/// This is the i64-result core shared by both the DataFusion UDF path and the
/// interpreted expression evaluator, so checked-overflow and div/rem-by-zero
/// semantics stay identical across both paths. OpenCypher integer division and
/// modulo truncate toward zero.
///
/// Returns `None` on overflow, on division by zero, on modulo by zero, or for a
/// non-arithmetic operator.
// Rust guideline compliant
pub(crate) fn checked_int_op(lhs: i64, rhs: i64, op: &BinaryOp) -> Option<i64> {
    match op {
        BinaryOp::Add => lhs.checked_add(rhs),
        BinaryOp::Sub => lhs.checked_sub(rhs),
        BinaryOp::Mul => lhs.checked_mul(rhs),
        // OpenCypher: integer / integer = integer (truncated toward zero)
        BinaryOp::Div => {
            if rhs == 0 {
                None
            } else {
                lhs.checked_div(rhs)
            }
        }
        BinaryOp::Mod => {
            if rhs == 0 {
                None
            } else {
                lhs.checked_rem(rhs)
            }
        }
        _ => None,
    }
}

/// Outcome of a per-row CypherValue arithmetic operation.
///
/// Distinguishes a genuine null operand (preserve Cypher 3-valued logic, append
/// null) from a hard error (integer overflow or division/modulo by zero, which
/// must abort the query) and from a successful CypherValue-encoded result.
// Rust guideline compliant
/// Wrap a corrupt-payload decode failure as a DataFusion execution error.
///
/// A payload whose tag matched but whose bytes did not decode is corruption,
/// not a type mismatch — the two used to be indistinguishable and every caller
/// resolved the ambiguity by substituting a default.
fn cv_decode_error(e: &uni_common::UniError) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::Execution(format!("corrupt CypherValue payload: {e}"))
}

enum CvArithOutcome {
    /// A successful result, as CypherValue-encoded bytes.
    Value(Vec<u8>),
    /// A genuine null operand: append a null (3VL).
    Null,
    /// A non-numeric operand (a string, list, temporal...), which the fast
    /// path does not evaluate: the whole batch goes to the slow path, which
    /// concatenates, appends or errors as `eval_binary_op` does. Answering
    /// NULL here made `n.s + x` NULL where the slow path answers `'ab1'`.
    Fallback,
    /// A hard error such as integer overflow or division by zero.
    Error(datafusion::error::DataFusionError),
}

/// Apply a checked integer arithmetic operator, encoding the CypherValue result.
///
/// Overflow and division/modulo by zero become a hard [`CvArithOutcome::Error`]
/// (matching the native integer path and the interpreted evaluator); a
/// non-arithmetic operator yields [`CvArithOutcome::Null`].
// Rust guideline compliant
fn apply_int_arithmetic(lhs: i64, rhs: i64, op: &BinaryOp) -> CvArithOutcome {
    use uni_common::cypher_value_codec::encode_int;
    if !matches!(
        op,
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod
    ) {
        return CvArithOutcome::Null;
    }
    match checked_int_op(lhs, rhs, op) {
        Some(v) => CvArithOutcome::Value(encode_int(v)),
        None => {
            let msg = if matches!(op, BinaryOp::Div | BinaryOp::Mod) && rhs == 0 {
                "division by zero"
            } else {
                "integer overflow"
            };
            CvArithOutcome::Error(datafusion::error::DataFusionError::Execution(msg.into()))
        }
    }
}

/// Apply a float arithmetic operator, encoding the CypherValue result.
///
/// Float arithmetic never errors (inf/NaN are valid Cypher); a non-arithmetic
/// operator yields [`CvArithOutcome::Null`].
// Rust guideline compliant
fn apply_float_arithmetic(lhs: f64, rhs: f64, op: &BinaryOp) -> CvArithOutcome {
    use uni_common::cypher_value_codec::encode_float;
    let result = match op {
        BinaryOp::Add => lhs + rhs,
        BinaryOp::Sub => lhs - rhs,
        BinaryOp::Mul => lhs * rhs,
        BinaryOp::Div => lhs / rhs, // Allows inf, -inf, NaN
        BinaryOp::Mod => lhs % rhs,
        _ => return CvArithOutcome::Null,
    };
    CvArithOutcome::Value(encode_float(result))
}

/// Perform arithmetic on a CypherValue-encoded LHS against an i64 RHS.
///
/// Returns [`CvArithOutcome::Fallback`] for a non-numeric operand and an
/// error for integer overflow or division by zero.
// Rust guideline compliant
fn cv_arithmetic_int(bytes: &[u8], rhs: i64, op: &BinaryOp) -> CvArithOutcome {
    use uni_common::cypher_value_codec::{TAG_FLOAT, TAG_INT, decode_float, decode_int, peek_tag};
    match peek_tag(bytes) {
        Some(TAG_INT) => match decode_int(bytes) {
            Ok(Some(lhs)) => apply_int_arithmetic(lhs, rhs, op),
            Ok(None) => CvArithOutcome::Null,
            Err(e) => CvArithOutcome::Error(cv_decode_error(&e)),
        },
        Some(TAG_FLOAT) => match decode_float(bytes) {
            Ok(Some(lhs)) => apply_float_arithmetic(lhs, rhs as f64, op),
            Ok(None) => CvArithOutcome::Null,
            Err(e) => CvArithOutcome::Error(cv_decode_error(&e)),
        },
        _ => CvArithOutcome::Fallback,
    }
}

/// Perform arithmetic on a CypherValue-encoded LHS against an f64 RHS.
///
/// Returns [`CvArithOutcome::Fallback`] for a non-numeric operand. Float
/// arithmetic itself never errors.
// Rust guideline compliant
fn cv_arithmetic_float(bytes: &[u8], rhs: f64, op: &BinaryOp) -> CvArithOutcome {
    match cv_bytes_as_f64(bytes) {
        Some(lhs) => apply_float_arithmetic(lhs, rhs, op),
        None => CvArithOutcome::Fallback,
    }
}

/// Resolve the dynamic return type of a Cypher arithmetic UDF from its arg types.
///
/// Keeps the result type type-preserving so the native overflow-checking Arrow
/// kernels can stay in their natural type: two `Int64` operands yield `Int64`,
/// any `Float64` operand (with no `LargeBinary`) yields `Float64`, and any
/// `LargeBinary` (CypherValue-encoded) operand falls back to `LargeBinary`. A
/// `Null` arg type is non-constraining: it matches the other operand, or
/// `LargeBinary` when nothing else constrains it. Every other combination keeps
/// the historical `LargeBinary` fallback so the CypherValue slow path applies.
///
/// This must agree with the array type each branch of [`try_fast_arithmetic`]
/// produces, otherwise DataFusion rejects the plan on a schema mismatch between
/// the declared `return_type` and the actual output column.
// Rust guideline compliant
pub(crate) fn cypher_arith_return_type(arg_types: &[DataType]) -> DataType {
    let any_large_binary = arg_types.iter().any(|t| matches!(t, DataType::LargeBinary));
    if any_large_binary {
        return DataType::LargeBinary;
    }
    // A float beside anything but a number or NULL (`2.5 * duration('P1D')`
    // is a duration) is not a float.
    let all_numeric_or_null = arg_types
        .iter()
        .all(|t| matches!(t, DataType::Int64 | DataType::Float64 | DataType::Null));
    let any_float = arg_types.iter().any(|t| matches!(t, DataType::Float64));
    if any_float && all_numeric_or_null {
        return DataType::Float64;
    }
    // No LargeBinary and no Float64: if every non-null arg is Int64, the result
    // is Int64. A lone Int64 alongside Null still resolves to Int64; all-Null or
    // anything else keeps the conservative LargeBinary fallback.
    let all_int_or_null = !arg_types.is_empty()
        && arg_types
            .iter()
            .all(|t| matches!(t, DataType::Int64 | DataType::Null));
    let any_int = arg_types.iter().any(|t| matches!(t, DataType::Int64));
    if all_int_or_null && any_int {
        DataType::Int64
    } else {
        DataType::LargeBinary
    }
}

/// Fast-path arithmetic for native and LargeBinary (CypherValue) operand types.
///
/// Returns `None` to fall through to the slow path, `Some(Ok(_))` when the fast
/// path produced a result, and `Some(Err(_))` when the fast path detected an
/// error condition (integer overflow or division/modulo by zero). The result
/// array type matches [`cypher_arith_return_type`] for the operand types:
/// `Int64` for `Int64 × Int64`, `Float64` for float/mixed numeric, and
/// `LargeBinary` for the CypherValue branches.
// Rust guideline compliant
fn try_fast_arithmetic(
    lhs: &ColumnarValue,
    rhs: &ColumnarValue,
    op: &BinaryOp,
) -> Option<DFResult<ColumnarValue>> {
    use arrow_array::builder::LargeBinaryBuilder;

    let (lhs_arr, rhs_arr) = match (lhs, rhs) {
        (ColumnarValue::Array(l), ColumnarValue::Array(r)) => (l, r),
        _ => return None,
    };

    match (lhs_arr.data_type(), rhs_arr.data_type()) {
        // Int64 vs Int64: use the native overflow-checking Arrow kernels and
        // keep a native Int64 result. The kernels error on overflow and on
        // division/modulo by zero (and handle `i64::MIN / -1`).
        (DataType::Int64, DataType::Int64) => Some(int_kernel_arithmetic(lhs_arr, rhs_arr, op)),

        // Mixed Int×Float or Float×Float: compute in Float64. Float kernels
        // never error (inf/NaN are valid Cypher per IEEE 754).
        (DataType::Int64, DataType::Float64)
        | (DataType::Float64, DataType::Int64)
        | (DataType::Float64, DataType::Float64) => {
            Some(float_kernel_arithmetic(lhs_arr, rhs_arr, op))
        }

        // LargeBinary vs Int64
        (DataType::LargeBinary, DataType::Int64) => {
            let lb_arr = lhs_arr.as_any().downcast_ref::<LargeBinaryArray>()?;
            let int_arr = rhs_arr.as_any().downcast_ref::<Int64Array>()?;
            let mut builder = LargeBinaryBuilder::new();
            for i in 0..lb_arr.len() {
                if lb_arr.is_null(i) || int_arr.is_null(i) {
                    builder.append_null();
                } else {
                    match cv_arithmetic_int(lb_arr.value(i), int_arr.value(i), op) {
                        CvArithOutcome::Value(bytes) => builder.append_value(&bytes),
                        CvArithOutcome::Null => builder.append_null(),
                        CvArithOutcome::Fallback => return None,
                        CvArithOutcome::Error(e) => return Some(Err(e)),
                    }
                }
            }
            Some(Ok(ColumnarValue::Array(Arc::new(builder.finish()))))
        }

        // LargeBinary vs Float64
        (DataType::LargeBinary, DataType::Float64) => {
            let lb_arr = lhs_arr.as_any().downcast_ref::<LargeBinaryArray>()?;
            let float_arr = rhs_arr.as_any().downcast_ref::<Float64Array>()?;
            let mut builder = LargeBinaryBuilder::new();
            for i in 0..lb_arr.len() {
                if lb_arr.is_null(i) || float_arr.is_null(i) {
                    builder.append_null();
                } else {
                    match cv_arithmetic_float(lb_arr.value(i), float_arr.value(i), op) {
                        CvArithOutcome::Value(bytes) => builder.append_value(&bytes),
                        CvArithOutcome::Null => builder.append_null(),
                        CvArithOutcome::Fallback => return None,
                        CvArithOutcome::Error(e) => return Some(Err(e)),
                    }
                }
            }
            Some(Ok(ColumnarValue::Array(Arc::new(builder.finish()))))
        }

        _ => None, // Fallback to slow path
    }
}

/// Run an overflow-checking integer arithmetic kernel over two `Int64` arrays.
///
/// Produces a native `Int64Array` wrapped in a `ColumnarValue::Array` and maps
/// any Arrow error (overflow, division/modulo by zero) to a
/// `DataFusionError::Execution`. A non-arithmetic operator surfaces as an
/// execution error.
// Rust guideline compliant
fn int_kernel_arithmetic(
    lhs_arr: &ArrayRef,
    rhs_arr: &ArrayRef,
    op: &BinaryOp,
) -> DFResult<ColumnarValue> {
    use arrow::compute::kernels::numeric::{add, div, mul, rem, sub};

    let result = match op {
        BinaryOp::Add => add(lhs_arr, rhs_arr),
        BinaryOp::Sub => sub(lhs_arr, rhs_arr),
        BinaryOp::Mul => mul(lhs_arr, rhs_arr),
        BinaryOp::Div => div(lhs_arr, rhs_arr),
        BinaryOp::Mod => rem(lhs_arr, rhs_arr),
        other => {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "unsupported integer arithmetic operator: {other:?}"
            )));
        }
    };
    result
        .map(ColumnarValue::Array)
        .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
}

/// Run a float arithmetic kernel after casting both operands to `Float64`.
///
/// Float arithmetic never errors: overflow yields `inf` and division by zero
/// yields `inf`/`NaN` per IEEE 754, all of which are valid Cypher floats.
// Rust guideline compliant
fn float_kernel_arithmetic(
    lhs_arr: &ArrayRef,
    rhs_arr: &ArrayRef,
    op: &BinaryOp,
) -> DFResult<ColumnarValue> {
    use arrow::compute::cast;
    use arrow::compute::kernels::numeric::{add, div, mul, rem, sub};

    let lhs_f = cast(lhs_arr, &DataType::Float64)
        .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
    let rhs_f = cast(rhs_arr, &DataType::Float64)
        .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;

    let result = match op {
        BinaryOp::Add => add(&lhs_f, &rhs_f),
        BinaryOp::Sub => sub(&lhs_f, &rhs_f),
        BinaryOp::Mul => mul(&lhs_f, &rhs_f),
        BinaryOp::Div => div(&lhs_f, &rhs_f),
        BinaryOp::Mod => rem(&lhs_f, &rhs_f),
        other => {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "unsupported float arithmetic operator: {other:?}"
            )));
        }
    };
    result
        .map(ColumnarValue::Array)
        .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
}

#[derive(Debug)]
struct CypherArithmeticUdf {
    name: String,
    op: BinaryOp,
    signature: Signature,
}

impl CypherArithmeticUdf {
    fn new(name: &str, op: BinaryOp) -> Self {
        Self {
            name: name.to_string(),
            op,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl PartialEq for CypherArithmeticUdf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for CypherArithmeticUdf {}

impl std::hash::Hash for CypherArithmeticUdf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl ScalarUDFImpl for CypherArithmeticUdf {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        // Type-preserving: Int64×Int64 → Int64, float/mixed → Float64, else
        // CypherValue-encoded LargeBinary. Must agree with the array type the
        // fast path produces for the same operand types.
        Ok(cypher_arith_return_type(arg_types))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "{}(): requires 2 arguments",
                self.name
            )));
        }

        // Try fast path first. `Some(Ok)` = handled, `Some(Err)` = handled and
        // errored (overflow / div-by-zero), `None` = fall through to slow path.
        if let Some(result) = try_fast_arithmetic(&args.args[0], &args.args[1], &self.op) {
            return result;
        }

        // Fallback to slow path. The output type MUST match the type promised by
        // `return_type` (carried on `return_field`) — for native Int64/Float64
        // arg types DataFusion promised Int64/Float64, not LargeBinary, so the
        // materialized array must match or DataFusion rejects on a schema
        // mismatch. `eval_binary_op` itself still errors on integer overflow /
        // division by zero.
        let output_type = args.return_field.data_type().clone();
        invoke_cypher_udf(args, &output_type, |val_args| {
            crate::expr_eval::eval_binary_op(&val_args[0], &self.op, &val_args[1])
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
        })
    }
}

// ============================================================================
// _cypher_xor, _cypher_and, _cypher_or, _cypher_regex: boolean-valued
// operators over operands of any type, with openCypher semantics
// ============================================================================

/// `XOR` under Kleene logic: NULL for a NULL operand, a type error for a
/// non-boolean one.
pub fn create_cypher_xor_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherBooleanOpUdf::new("_cypher_xor", BinaryOp::Xor))
}

/// `AND` over operands of any type (a dynamically typed property, NULL): an
/// operand `false` decides it whatever the other operand is, so the answer
/// does not depend on which rows share a batch.
pub fn create_cypher_and_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherBooleanOpUdf::new("_cypher_and", BinaryOp::And))
}

/// `OR` over operands of any type; an operand `true` decides it. See
/// [`create_cypher_and_udf`].
pub fn create_cypher_or_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherBooleanOpUdf::new("_cypher_or", BinaryOp::Or))
}

/// `=~` over operands of any type: NULL for a NULL operand. Evaluates under
/// the runtime installed on the calling task, or the defaults.
pub fn create_cypher_regex_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherBooleanOpUdf::new("_cypher_regex", BinaryOp::Regex))
}

/// `=~` evaluated under `runtime`: its backtrack limit, and its deadline and
/// cancellation checked as rows are matched.
///
/// A query registers its own instance, because DataFusion evaluates
/// partitions on spawned tasks that a task-local does not reach.
pub fn create_cypher_regex_udf_with_runtime(
    runtime: Arc<crate::expr_eval::RegexRuntime>,
) -> ScalarUDF {
    let mut udf = CypherBooleanOpUdf::new("_cypher_regex", BinaryOp::Regex);
    udf.regex_runtime = Some(runtime);
    ScalarUDF::new_from_impl(udf)
}

/// A boolean-valued binary operator evaluated per row by
/// [`crate::expr_eval::eval_binary_op`], for operands DataFusion's own
/// operators do not take (a CypherValue, a NULL literal) or evaluate
/// differently (DataFusion's `AND`/`OR` skip the right operand when the left
/// one decides the whole batch).
#[derive(Debug)]
struct CypherBooleanOpUdf {
    name: &'static str,
    op: BinaryOp,
    signature: Signature,
    /// For `=~`: the query's runtime, when the query registered one.
    regex_runtime: Option<Arc<crate::expr_eval::RegexRuntime>>,
}

impl CypherBooleanOpUdf {
    fn new(name: &'static str, op: BinaryOp) -> Self {
        Self {
            name,
            op,
            signature: Signature::any(2, Volatility::Immutable),
            regex_runtime: None,
        }
    }

    fn runtime(&self) -> Arc<crate::expr_eval::RegexRuntime> {
        self.regex_runtime
            .clone()
            .unwrap_or_else(crate::expr_eval::current_regex_runtime)
    }
}

impl PartialEq for CypherBooleanOpUdf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for CypherBooleanOpUdf {}

impl Hash for CypherBooleanOpUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl ScalarUDFImpl for CypherBooleanOpUdf {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "{}(): requires 2 arguments",
                self.name
            )));
        }
        // Two native boolean operands: Arrow's Kleene kernels answer exactly
        // what `eval_binary_op` does, without a per-row decode.
        if matches!(self.op, BinaryOp::And | BinaryOp::Or)
            && args
                .arg_fields
                .iter()
                .all(|f| matches!(f.data_type(), DataType::Boolean))
        {
            let len = args.number_rows;
            let left = args.args[0].clone().into_array(len)?;
            let right = args.args[1].clone().into_array(len)?;
            let (Some(l), Some(r)) = (
                left.as_any().downcast_ref::<BooleanArray>(),
                right.as_any().downcast_ref::<BooleanArray>(),
            ) else {
                return Err(datafusion::error::DataFusionError::Internal(format!(
                    "{}(): boolean operands did not downcast",
                    self.name
                )));
            };
            let result = if self.op == BinaryOp::And {
                arrow::compute::kernels::boolean::and_kleene(l, r)?
            } else {
                arrow::compute::kernels::boolean::or_kleene(l, r)?
            };
            return Ok(ColumnarValue::Array(Arc::new(result)));
        }
        if self.op == BinaryOp::Regex
            && args.arg_fields.iter().all(|f| {
                matches!(
                    f.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
            })
        {
            return regex_match_strings(
                &args.args[0],
                &args.args[1],
                args.number_rows,
                &self.runtime(),
            );
        }
        let op = self.op;
        let runtime = (op == BinaryOp::Regex).then(|| self.runtime());
        invoke_cypher_udf(args, &DataType::Boolean, |val_args| {
            // A logical operator reads a string-encoded boolean (UNWIND over
            // a Utf8 column) as the boolean, as the logical path's cast does.
            let coerce_bool = |v: &Value| -> Value {
                match v {
                    Value::String(s) if op != BinaryOp::Regex && s == "true" => Value::Bool(true),
                    Value::String(s) if op != BinaryOp::Regex && s == "false" => Value::Bool(false),
                    other => other.clone(),
                }
            };
            let left = coerce_bool(&val_args[0]);
            let right = coerce_bool(&val_args[1]);
            let eval = || crate::expr_eval::eval_binary_op(&left, &op, &right);
            match &runtime {
                Some(rt) => crate::expr_eval::REGEX_RUNTIME.sync_scope(rt.clone(), eval),
                None => eval(),
            }
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
        })
    }
}

/// `subject =~ pattern` over two string operands, vectorized: the full-match
/// semantics of [`crate::expr_eval::compile_cypher_regex`], NULL for a NULL
/// operand, and one compile (or cache hit) per batch for a constant pattern.
fn regex_match_strings(
    subject: &ColumnarValue,
    pattern: &ColumnarValue,
    rows: usize,
    runtime: &crate::expr_eval::RegexRuntime,
) -> DFResult<ColumnarValue> {
    let as_large_strings = |v: &ColumnarValue| -> DFResult<LargeStringArray> {
        let array = arrow::compute::cast(&v.clone().into_array(rows)?, &DataType::LargeUtf8)?;
        array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .cloned()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "_cypher_regex(): string operand did not downcast".to_string(),
                )
            })
    };
    let subjects = as_large_strings(subject)?;
    let result: BooleanArray = match pattern {
        ColumnarValue::Scalar(scalar) => match scalar_to_string(scalar)? {
            None => BooleanArray::new_null(subjects.len()),
            Some(p) => crate::expr_eval::with_cached_regex(&p, runtime.backtrack_limit(), |re| {
                // The deadline is checked before every row a backtracking
                // match answers (each can take up to the backtrack limit),
                // and every 64 rows of linear-time matching.
                let every = if re.route() == crate::java_regex::Route::Backtracking {
                    1
                } else {
                    64
                };
                subjects
                    .iter()
                    .enumerate()
                    .map(|(i, s)| {
                        if i % every == 0 {
                            runtime.check()?;
                        }
                        s.map(|s| re.is_match(s).map_err(|e| anyhow::anyhow!("{e}")))
                            .transpose()
                    })
                    .collect::<anyhow::Result<BooleanArray>>()
            })
            .map_err(to_datafusion_err)?
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?,
        },
        ColumnarValue::Array(_) => {
            let patterns = as_large_strings(pattern)?;
            subjects
                .iter()
                .zip(patterns.iter())
                .map(|(s, p)| match (s, p) {
                    (Some(s), Some(p)) => {
                        crate::expr_eval::cypher_regex_is_match_in(runtime, s, p).map(Some)
                    }
                    _ => Ok(None),
                })
                .collect::<anyhow::Result<BooleanArray>>()
                .map_err(to_datafusion_err)?
        }
    };
    Ok(ColumnarValue::Array(Arc::new(result)))
}

/// The string held by a string scalar, `None` for a NULL one.
fn scalar_to_string(scalar: &ScalarValue) -> DFResult<Option<String>> {
    match scalar {
        ScalarValue::Utf8(s) | ScalarValue::LargeUtf8(s) | ScalarValue::Utf8View(s) => {
            Ok(s.clone())
        }
        other => Err(datafusion::error::DataFusionError::Internal(format!(
            "_cypher_regex(): expected a string pattern, got {other:?}"
        ))),
    }
}

// ============================================================================
// _cypher_pow: `^`, always a float
// ============================================================================

/// `^` over operands of any type: a float for two numbers, NULL for a NULL
/// operand (whatever the other one is), and a type error otherwise.
pub fn create_cypher_pow_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherPowUdf::new())
}

#[derive(Debug)]
struct CypherPowUdf {
    signature: Signature,
}

impl CypherPowUdf {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(CypherPowUdf);

impl ScalarUDFImpl for CypherPowUdf {
    fn name(&self) -> &str {
        "_cypher_pow"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() != 2 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_pow(): requires 2 arguments".to_string(),
            ));
        }
        // Two native numeric operands: vectorized, through Float64.
        if args
            .arg_fields
            .iter()
            .all(|f| matches!(f.data_type(), DataType::Int64 | DataType::Float64))
        {
            let len = args.number_rows;
            let as_f64 = |c: &ColumnarValue| -> DFResult<ArrayRef> {
                Ok(arrow::compute::cast(
                    &c.clone().into_array(len)?,
                    &DataType::Float64,
                )?)
            };
            let (left, right) = (as_f64(&args.args[0])?, as_f64(&args.args[1])?);
            let (Some(l), Some(r)) = (
                left.as_any().downcast_ref::<Float64Array>(),
                right.as_any().downcast_ref::<Float64Array>(),
            ) else {
                return Err(datafusion::error::DataFusionError::Internal(
                    "_cypher_pow(): Float64 cast did not downcast".to_string(),
                ));
            };
            let result: Float64Array = arrow::compute::binary(l, r, f64::powf)?;
            return Ok(ColumnarValue::Array(Arc::new(result)));
        }
        invoke_cypher_udf(args, &DataType::Float64, |val_args| {
            crate::expr_eval::eval_binary_op(&val_args[0], &BinaryOp::Pow, &val_args[1])
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
        })
    }
}

// ============================================================================
// _cv_to_bool(value) -> Boolean
// Decode CypherValue (LargeBinary) to boolean for boolean context (WHERE, CASE WHEN).
// This is the ONLY extract UDF we keep - all other operations route through Cypher UDFs.
// ============================================================================

pub fn create_cv_to_bool_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CvToBoolUdf::new())
}

#[derive(Debug)]
struct CvToBoolUdf {
    signature: Signature,
}

impl CvToBoolUdf {
    fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::LargeBinary], Volatility::Immutable),
        }
    }
}

impl_udf_eq_hash!(CvToBoolUdf);

impl ScalarUDFImpl for CvToBoolUdf {
    fn name(&self) -> &str {
        "_cv_to_bool"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if args.args.len() != 1 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cv_to_bool() requires exactly 1 argument".to_string(),
            ));
        }

        match &args.args[0] {
            ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(bytes))) => {
                let b = cv_bool(bytes)?;
                Ok(ColumnarValue::Scalar(ScalarValue::Boolean(b)))
            }
            ColumnarValue::Scalar(_) => Ok(ColumnarValue::Scalar(ScalarValue::Boolean(None))),
            ColumnarValue::Array(arr) => {
                let lb_arr = arr
                    .as_any()
                    .downcast_ref::<arrow_array::LargeBinaryArray>()
                    .ok_or_else(|| {
                        datafusion::error::DataFusionError::Execution(format!(
                            "_cv_to_bool(): expected LargeBinary array, got {:?}",
                            arr.data_type()
                        ))
                    })?;

                let mut builder = arrow_array::builder::BooleanBuilder::with_capacity(lb_arr.len());

                for i in 0..lb_arr.len() {
                    if lb_arr.is_null(i) {
                        builder.append_null();
                    } else {
                        let bytes = lb_arr.value(i);
                        builder.append_option(cv_bool(bytes)?);
                    }
                }
                Ok(ColumnarValue::Array(Arc::new(builder.finish())))
            }
        }
    }
}

// ============================================================================
// _cypher_size(value) -> Int64
// Polymorphic SIZE/LENGTH: dispatches on runtime type
// ============================================================================

cypher_scalar_udf! {
    create_cypher_size_udf => CypherSizeUdf,
    name: "_cypher_size",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::Int64,
    invoke(args) {
    if args.args.len() != 1 {
        return Err(datafusion::error::DataFusionError::Execution(
            "_cypher_size() requires exactly 1 argument".to_string(),
        ));
    }

    match &args.args[0] {
        ColumnarValue::Scalar(scalar) => {
            let result = cypher_size_scalar(scalar)?;
            Ok(ColumnarValue::Scalar(result))
        }
        // A VECTOR(n) column is a FixedSizeList: every non-null row measures n,
        // so answer the whole batch from the width, without a per-row scalar.
        ColumnarValue::Array(arr) if matches!(arr.data_type(), DataType::FixedSizeList(..)) => {
            let width = match arr.data_type() {
                DataType::FixedSizeList(_, n) => i64::from(*n),
                _ => unreachable!("guarded by the match arm"),
            };
            let sizes: arrow_array::Int64Array = (0..arr.len())
                .map(|i| (!arr.is_null(i)).then_some(width))
                .collect();
            Ok(ColumnarValue::Array(Arc::new(sizes)))
        }
        ColumnarValue::Array(arr) => {
            let mut results: Vec<Option<i64>> = Vec::with_capacity(arr.len());
            for i in 0..arr.len() {
                if arr.is_null(i) {
                    results.push(None);
                } else {
                    let scalar = ScalarValue::try_from_array(arr, i)?;
                    match cypher_size_scalar(&scalar)? {
                        ScalarValue::Int64(v) => results.push(v),
                        _ => results.push(None),
                    }
                }
            }
            let arr: ArrayRef = Arc::new(arrow_array::Int64Array::from(results));
            Ok(ColumnarValue::Array(arr))
        }
    }
    }
}

fn cypher_size_scalar(scalar: &ScalarValue) -> DFResult<ScalarValue> {
    match scalar {
        // String types — return character count
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => {
            Ok(ScalarValue::Int64(Some(s.chars().count() as i64)))
        }
        // List types — return list length
        // ScalarValue::List wraps Arc<GenericListArray<i32>> with a single element
        ScalarValue::List(arr) => {
            if arr.is_empty() || arr.is_null(0) {
                Ok(ScalarValue::Int64(None))
            } else {
                Ok(ScalarValue::Int64(Some(arr.value(0).len() as i64)))
            }
        }
        ScalarValue::LargeList(arr) => {
            if arr.is_empty() || arr.is_null(0) {
                Ok(ScalarValue::Int64(None))
            } else {
                Ok(ScalarValue::Int64(Some(arr.value(0).len() as i64)))
            }
        }
        // FixedSizeList — a VECTOR(n) value; its size is the dimension count.
        ScalarValue::FixedSizeList(arr) => {
            if arr.is_empty() || arr.is_null(0) {
                Ok(ScalarValue::Int64(None))
            } else {
                Ok(ScalarValue::Int64(Some(i64::from(arr.value_length()))))
            }
        }
        // LargeBinary (CypherValue) — decode and check type
        ScalarValue::LargeBinary(Some(b)) => {
            let uni_val = uni_common::cypher_value_codec::decode(b).map_err(|e| {
                datafusion::error::DataFusionError::Execution(format!(
                    "length(): the argument failed to decode: {e}"
                ))
            })?;
            match &uni_val {
                    uni_common::Value::Node(_) => {
                        Err(datafusion::error::DataFusionError::Execution(
                            "TypeError: InvalidArgumentValue - length() is not supported for Node values".to_string(),
                        ))
                    }
                    uni_common::Value::Edge(_) => {
                        Err(datafusion::error::DataFusionError::Execution(
                            "TypeError: InvalidArgumentValue - length() is not supported for Relationship values".to_string(),
                        ))
                    }
                    // A path's length is its relationship count, as
                    // `expr_eval::eval_length` has always had it. Without this
                    // arm a path fell to the catch-all below, which renders it
                    // as the JSON object `{nodes, relationships}` and returns
                    // that object's *key count* — so every path, of any length,
                    // measured 2. Plausible enough to survive: a one-hop path
                    // is 2 nodes, and 2 is what came back.
                    uni_common::Value::Path(path) => {
                        Ok(ScalarValue::Int64(Some(path.edges.len() as i64)))
                    }
                    _ => {
                        let type_name = uni_val.type_name();
                        let json_val: serde_json::Value = uni_val.into();
                        match json_val {
                            serde_json::Value::Array(arr) => Ok(ScalarValue::Int64(Some(arr.len() as i64))),
                            serde_json::Value::String(s) => {
                                Ok(ScalarValue::Int64(Some(s.chars().count() as i64)))
                            }
                            serde_json::Value::Object(m) => Ok(ScalarValue::Int64(Some(m.len() as i64))),
                            // Null in, null out: the Cypher convention for a
                            // function applied to a missing value.
                            serde_json::Value::Null => Ok(ScalarValue::Int64(None)),
                            // A number or a boolean has no length. Answering
                            // null was indistinguishable from "an empty
                            // collection" and from "this encoding was not
                            // understood" — and the second reading is what hid
                            // a missing `Value::Path` arm in this very match
                            // until `length(p)` was caught measuring a JSON
                            // object's key count. The outer match already
                            // errors on a type it does not know; this one now
                            // agrees with it.
                            _ => Err(datafusion::error::DataFusionError::Execution(format!(
                                "TypeError: InvalidArgumentValue - length() is not supported \
                                 for {type_name} values"
                            ))),
                        }
                    }
                }
        }
        // Map type — return number of keys
        ScalarValue::Map(arr) => {
            if arr.is_empty() || arr.is_null(0) {
                Ok(ScalarValue::Int64(None))
            } else {
                // MapArray wraps a single map entry; value(0) returns the entries struct
                Ok(ScalarValue::Int64(Some(arr.value(0).len() as i64)))
            }
        }
        // Struct — for path structs (nodes + relationships), return edge count
        ScalarValue::Struct(arr) => {
            if arr.is_null(0) {
                Ok(ScalarValue::Int64(None))
            } else {
                let schema = arr.fields();
                let field_names: Vec<&str> = schema.iter().map(|f| f.name().as_str()).collect();
                // Check if this is a node struct (_vid field present, no "relationships" field)
                if field_names.contains(&"_vid") && !field_names.contains(&"relationships") {
                    return Err(datafusion::error::DataFusionError::Execution(
                        "TypeError: InvalidArgumentValue - length() is not supported for Node values".to_string(),
                    ));
                }
                // Check if this is an edge struct (_eid or _src/_dst fields)
                if field_names.contains(&"_eid")
                    || (field_names.contains(&"_src") && field_names.contains(&"_dst"))
                {
                    return Err(datafusion::error::DataFusionError::Execution(
                        "TypeError: InvalidArgumentValue - length() is not supported for Relationship values".to_string(),
                    ));
                }
                // Path struct: has "relationships" field
                if let Some((rels_idx, _)) = schema
                    .iter()
                    .enumerate()
                    .find(|(_, f)| f.name() == "relationships")
                {
                    // Path struct: length = number of relationships
                    let rels_col = arr.column(rels_idx);
                    if let Some(list_arr) =
                        rels_col.as_any().downcast_ref::<arrow_array::ListArray>()
                    {
                        if list_arr.is_null(0) {
                            Ok(ScalarValue::Int64(Some(0)))
                        } else {
                            Ok(ScalarValue::Int64(Some(list_arr.value(0).len() as i64)))
                        }
                    } else {
                        Ok(ScalarValue::Int64(Some(arr.num_columns() as i64)))
                    }
                } else {
                    Ok(ScalarValue::Int64(Some(arr.num_columns() as i64)))
                }
            }
        }
        // Null
        ScalarValue::Null
        | ScalarValue::Utf8(None)
        | ScalarValue::LargeUtf8(None)
        | ScalarValue::LargeBinary(None) => Ok(ScalarValue::Int64(None)),
        // Name the type, never the value: `{other:?}` printed the whole value,
        // which for a 1024-dim vector buried the message under 1024 floats.
        other => Err(datafusion::error::DataFusionError::Execution(format!(
            "TypeError: InvalidArgumentValue - size() is not supported for values of type {}",
            other.data_type()
        ))),
    }
}

// ============================================================================
// _cypher_list_compare(left_list, right_list, op_string) -> Boolean
// Lexicographic list ordering for Cypher comparison semantics
// ============================================================================

cypher_scalar_udf! {
    create_cypher_list_compare_udf => CypherListCompareUdf,
    name: "_cypher_list_compare",
    signature: Signature::any(3, Volatility::Immutable),
    return_type: DataType::Boolean,
    invoke(args) {
    let output_type = DataType::Boolean;
    invoke_cypher_udf(args, &output_type, |val_args| {
        if val_args.len() != 3 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_list_compare(): requires 3 arguments (left, right, op)".to_string(),
            ));
        }

        let left = &val_args[0];
        let right = &val_args[1];
        let op_str = match &val_args[2] {
            Value::String(s) => s.as_str(),
            _ => {
                return Err(datafusion::error::DataFusionError::Execution(
                    "_cypher_list_compare(): op must be a string".to_string(),
                ));
            }
        };

        let (left_items, right_items) = match (left, right) {
            (Value::List(l), Value::List(r)) => (l, r),
            (Value::Null, _) | (_, Value::Null) => return Ok(Value::Null),
            _ => {
                return Err(datafusion::error::DataFusionError::Execution(
                    "_cypher_list_compare(): both arguments must be lists".to_string(),
                ));
            }
        };

        // Element-wise comparison using Cypher ordering semantics
        let cmp = cypher_list_cmp(left_items, right_items);

        let result = match (op_str, cmp) {
            (_, None) => Value::Null,
            ("lt", Some(ord)) => Value::Bool(ord == std::cmp::Ordering::Less),
            ("lteq", Some(ord)) => Value::Bool(ord != std::cmp::Ordering::Greater),
            ("gt", Some(ord)) => Value::Bool(ord == std::cmp::Ordering::Greater),
            ("gteq", Some(ord)) => Value::Bool(ord != std::cmp::Ordering::Less),
            _ => {
                return Err(datafusion::error::DataFusionError::Execution(format!(
                    "_cypher_list_compare(): unknown op '{}'",
                    op_str
                )));
            }
        };

        Ok(result)
    })
    }
}

// ============================================================================
// _map_project(key1, val1, key2, val2, ...) -> LargeBinary (CypherValue)
// ============================================================================

cypher_scalar_udf! {
    create_map_project_udf => MapProjectUdf,
    name: "_map_project",
    signature: Signature::new(TypeSignature::VariadicAny, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    let output_type = DataType::LargeBinary;
    invoke_cypher_udf(args, &output_type, |val_args| {
        let mut result_map = std::collections::HashMap::new();
        let mut i = 0;
        while i + 1 < val_args.len() {
            let key = &val_args[i];
            let value = &val_args[i + 1];
            if let Some(k) = key.as_str() {
                if k == "__all__" {
                    // AllProperties: expand entity map, skip reserved keys
                    match value {
                        Value::Map(map) => {
                            // Prefer `_all_props` (the CypherValue-encoded
                            // property map, which round-trips raw `Bytes`
                            // losslessly) over the top-level struct columns,
                            // where a raw `Bytes` property decodes to Null
                            // because `named_struct` drops the `uni_raw_bytes`
                            // marker. Mirrors `properties()` for consistency.
                            let source = match map.get("_all_props") {
                                Some(Value::Map(all)) => all,
                                _ => map,
                            };
                            for (mk, mv) in source {
                                if !uni_common::core::schema::is_reserved_property_name(mk) {
                                    result_map.insert(mk.clone(), mv.clone());
                                }
                            }
                        }
                        Value::Node(node) => {
                            for (pk, pv) in &node.properties {
                                result_map.insert(pk.clone(), pv.clone());
                            }
                        }
                        Value::Edge(edge) => {
                            for (pk, pv) in &edge.properties {
                                result_map.insert(pk.clone(), pv.clone());
                            }
                        }
                        _ => {}
                    }
                } else {
                    result_map.insert(k.to_string(), value.clone());
                }
            }
            i += 2;
        }
        Ok(Value::Map(result_map))
    })
    }
}

// ============================================================================
// _make_cypher_list(arg0, arg1, ...) -> LargeBinary (CypherValue array)
// ============================================================================

cypher_scalar_udf! {
    create_make_cypher_list_udf => MakeCypherListUdf,
    name: "_make_cypher_list",
    signature: Signature::new(TypeSignature::VariadicAny, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    let output_type = DataType::LargeBinary;
    invoke_cypher_udf(args, &output_type, |val_args| {
        Ok(Value::List(val_args.to_vec()))
    })
    }
}

/// Equality for `IN`, which must reconcile the two ways an entity reaches this
/// UDF.
///
/// `translate_in_expression` rewrites a node/edge variable on the *left* of `IN`
/// down to its bare `_vid` / `_eid` `Int64` column, because a list injected from
/// a parameter holds ids rather than entities. It does not rewrite the right
/// side, so a list built in the query itself — `[countryX, countryY]`, or
/// anything from `collect()` — still holds whole entities. The comparison was
/// then `Int` against `Node`, which is unequal for every row: `n IN [n]`
/// returned false, silently and with no error.
///
/// Matching an entity against a bare id here restores the id-list contract the
/// left-hand rewrite assumes, in the one place that can see both sides. It adds
/// no new looseness to `IN`: because that rewrite already replaces the entity
/// with its id, `n IN [1, 2]` compares ids today regardless.
///
/// Entity-against-entity is left to `cypher_eq`, which compares by identity.
fn entity_aware_eq(left: &Value, right: &Value) -> Option<bool> {
    fn entity_id(v: &Value) -> Option<i64> {
        // An entity that came through a projection arrives as a map carrying
        // `_vid` / `_eid` alongside its properties, not as a typed `Node` or
        // `Edge`. Both encodings are live, and missing one is what made the
        // first attempt at this fix a no-op — so the question is asked once,
        // through the accessor, which also covers the `_id` spelling and the
        // serde string form that the hand-rolled map arm still missed (#234).
        v.entity_ref().map(|e| match e {
            EntityRef::Vertex(vid) => vid.as_u64() as i64,
            EntityRef::Edge(eid) => eid.as_u64() as i64,
        })
    }
    match (entity_id(left), entity_id(right)) {
        // Exactly one side is an entity and the other is a bare id.
        (Some(id), None) => match right.as_i64() {
            Some(other) => Some(id == other),
            None => cypher_eq(left, right),
        },
        (None, Some(id)) => match left.as_i64() {
            Some(other) => Some(id == other),
            None => cypher_eq(left, right),
        },
        _ => cypher_eq(left, right),
    }
}

// ============================================================================
// _cypher_in(element, list) -> Boolean (nullable)
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_in` UDF for Cypher's `x IN list` semantics.
    ///
    /// Handles all list representations (native List, Utf8 json-encoded, LargeBinary CypherValue)
    /// via `invoke_cypher_udf` which converts everything to `Value` first.
    ///
    /// Cypher IN semantics (3-valued logic):
    /// - list is null → null
    /// - x found in list → true
    /// - x not found, list contains null → null
    /// - x not found, no nulls → false
    /// - x is null, list empty → false
    /// - x is null, list non-empty → null
    create_cypher_in_udf => CypherInUdf,
    name: "_cypher_in",
    signature: Signature::any(2, Volatility::Immutable),
    return_type: DataType::Boolean,
    invoke(args) {
    // A literal or parameter list is the same on every row: index it once and
    // probe it per row, instead of scanning it per row (see `InListIndex`).
    if let Some(out) = in_list::invoke_constant_list(&args)? {
        return Ok(out);
    }
    // A list column is decoded and indexed once per run of identical rows
    // (see `invoke_column_list`), the IC5 shape.
    if let Some(out) = in_list::invoke_column_list(&args)? {
        return Ok(out);
    }
    invoke_cypher_udf(args, &DataType::Boolean, |vals| {
        if vals.len() != 2 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_in(): requires 2 arguments".to_string(),
            ));
        }
        let element = &vals[0];
        let list_val = &vals[1];

        // If list is null, result is null
        if list_val.is_null() {
            return Ok(Value::Null);
        }

        // Extract list items
        let items = match list_val {
            Value::List(items) => items.as_slice(),
            _ => {
                return Err(datafusion::error::DataFusionError::Execution(format!(
                    "_cypher_in(): second argument must be a list, got {:?}",
                    list_val
                )));
            }
        };

        Ok(in_list::scan_membership(element, items))
    })
    }
}

// ============================================================================
// _cypher_has_labels(entity, label, ...) -> Boolean
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_has_labels` UDF: `entity:L1:L2` on a whole-entity
    /// value.
    ///
    /// A scanned node carries its labels in a flat `{var}._labels` column, and
    /// `LabelCheck` compiles against that. A node that arrives as one value — an
    /// `UNWIND` element, a list item, a map — has no such column, so the check
    /// reads the labels off the value instead. Either encoding of a node or an
    /// edge is accepted: a node has all the labels, an edge has the one type.
    /// `null` gives `null`; any other value is not an entity and gives `false`.
    create_cypher_has_labels_udf => CypherHasLabelsUdf,
    name: "_cypher_has_labels",
    signature: Signature::variadic_any(Volatility::Immutable),
    return_type: DataType::Boolean,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::Boolean, |vals| {
        let Some((entity, wanted)) = vals.split_first() else {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_has_labels(): requires an entity argument".to_string(),
            ));
        };
        let wanted: Vec<&str> = wanted
            .iter()
            .map(|v| match v {
                Value::String(s) => Ok(s.as_str()),
                other => Err(datafusion::error::DataFusionError::Execution(format!(
                    "_cypher_has_labels(): a label must be a string, got {other:?}"
                ))),
            })
            .collect::<DFResult<_>>()?;
        if entity.is_null() {
            return Ok(Value::Null);
        }
        if let Some(labels) = entity.entity_labels() {
            return Ok(Value::Bool(
                wanted.iter().all(|w| labels.iter().any(|have| have == w)),
            ));
        }
        match entity.edge_type_ref() {
            Some(uni_common::value::EdgeTypeRef::Name(name)) => {
                Ok(Value::Bool(wanted.len() == 1 && wanted[0] == name))
            }
            // A type id cannot be named without the schema; answering `false`
            // would silently drop the row.
            Some(uni_common::value::EdgeTypeRef::Id(id)) => {
                Err(datafusion::error::DataFusionError::Execution(format!(
                    "_cypher_has_labels(): relationship carries only type id {id}, \
                     which cannot be checked against a type name here"
                )))
            }
            None => Ok(Value::Bool(false)),
        }
    })
    }
}

// ============================================================================
// _cypher_list_concat(left, right) -> LargeBinary (CypherValue)
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_list_concat` UDF for Cypher `list + list` concatenation.
    create_cypher_list_concat_udf => CypherListConcatUdf,
    name: "_cypher_list_concat",
    signature: Signature::any(2, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::LargeBinary, |vals| {
        if vals.len() != 2 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_list_concat(): requires 2 arguments".to_string(),
            ));
        }
        // If either is null, result is null
        if vals[0].is_null() || vals[1].is_null() {
            return Ok(Value::Null);
        }
        match (&vals[0], &vals[1]) {
            (Value::List(left), Value::List(right)) => {
                let mut result = left.clone();
                result.extend(right.iter().cloned());
                Ok(Value::List(result))
            }
            // When both sides are CypherValue we can't distinguish list+scalar
            // from list+list at compile time; handle append/prepend here too
            (Value::List(list), elem) => {
                let mut result = list.clone();
                result.push(elem.clone());
                Ok(Value::List(result))
            }
            (elem, Value::List(list)) => {
                let mut result = vec![elem.clone()];
                result.extend(list.iter().cloned());
                Ok(Value::List(result))
            }
            _ => {
                // Neither is a list — fall back to regular addition
                // (dispatch routes all CypherValue Plus here because LargeBinary matches)
                crate::expr_eval::eval_binary_op(
                    &vals[0],
                    &uni_cypher::ast::BinaryOp::Add,
                    &vals[1],
                )
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
            }
        }
    })
    }
}

// ============================================================================
// _cypher_list_append(left, right) -> LargeBinary (CypherValue)
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_list_append` UDF for Cypher `list + element` or `element + list`.
    create_cypher_list_append_udf => CypherListAppendUdf,
    name: "_cypher_list_append",
    signature: Signature::any(2, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::LargeBinary, |vals| {
        if vals.len() != 2 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_list_append(): requires 2 arguments".to_string(),
            ));
        }
        let left = &vals[0];
        let right = &vals[1];

        // If either is null, result is null
        if left.is_null() || right.is_null() {
            return Ok(Value::Null);
        }

        match (left, right) {
            // list + scalar → append
            (Value::List(list), elem) => {
                let mut result = list.clone();
                result.push(elem.clone());
                Ok(Value::List(result))
            }
            // scalar + list → prepend
            (elem, Value::List(list)) => {
                let mut result = vec![elem.clone()];
                result.extend(list.iter().cloned());
                Ok(Value::List(result))
            }
            _ => Err(datafusion::error::DataFusionError::Execution(format!(
                "_cypher_list_append(): at least one argument must be a list, got {:?} and {:?}",
                left, right
            ))),
        }
    })
    }
}

/// Reads an encoded value in a boolean context (`WHERE`, `CASE WHEN`).
///
/// An encoded NULL is NULL, so `NOT` over it stays NULL. Anything that is not a
/// boolean is a type error, as in Cypher. Both used to read as `false`: the row
/// silently failed a `WHERE`, and under `NOT` silently passed it. A boolean tag
/// whose payload does not decode is corruption and is reported too.
fn cv_bool(bytes: &[u8]) -> DFResult<Option<bool>> {
    use uni_common::cypher_value_codec::{TAG_BOOL, TAG_NULL, decode_bool, peek_tag};
    match peek_tag(bytes) {
        Some(TAG_BOOL) => decode_bool(bytes).map_err(|e| cv_decode_error(&e)),
        Some(TAG_NULL) => Ok(None),
        _ => {
            let value =
                uni_common::cypher_value_codec::decode(bytes).map_err(|e| cv_decode_error(&e))?;
            Err(datafusion::error::DataFusionError::Execution(format!(
                "TypeError: expected a boolean, got {value:?}"
            )))
        }
    }
}

// ============================================================================
// _cypher_list_slice(list, start, end) -> LargeBinary (CypherValue)
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_list_slice` UDF for Cypher list slicing on CypherValue-encoded lists.
    create_cypher_list_slice_udf => CypherListSliceUdf,
    name: "_cypher_list_slice",
    signature: Signature::any(3, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::LargeBinary, |vals| {
        if vals.len() != 3 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_list_slice(): requires 3 arguments (list, start, end)".to_string(),
            ));
        }
        // Null list → null
        if vals[0].is_null() {
            return Ok(Value::Null);
        }
        // A declared `VECTOR` reads back as `Value::Vector`; it slices like the
        // list of floats it was written as, into a list.
        let as_list;
        let list = match &vals[0] {
            Value::List(l) => l,
            Value::Vector(v) => {
                as_list = v.iter().map(|f| Value::Float(f64::from(*f))).collect::<Vec<_>>();
                &as_list
            }
            _ => {
                return Err(datafusion::error::DataFusionError::Execution(format!(
                    "_cypher_list_slice(): first argument must be a list, got {:?}",
                    vals[0]
                )));
            }
        };
        // Null bounds → null result
        if vals[1].is_null() || vals[2].is_null() {
            return Ok(Value::Null);
        }

        let len = list.len() as i64;
        // A bound that is not an integer is a type error, as in Cypher. It
        // used to read as 0 (start) or the length (end), returning a slice the
        // query never asked for.
        let bound = |v: &Value| match v {
            Value::Int(i) => Ok(*i),
            other => Err(datafusion::error::DataFusionError::Execution(format!(
                "TypeError: a list slice bound must be an integer, got {other:?}"
            ))),
        };
        let raw_start = bound(&vals[1])?;
        let raw_end = bound(&vals[2])?;

        // Resolve negative indices: if idx < 0 → len + idx (clamp to 0)
        let start = if raw_start < 0 {
            (len + raw_start).max(0) as usize
        } else {
            (raw_start).min(len) as usize
        };
        let end = if raw_end == i64::MAX {
            len as usize
        } else if raw_end < 0 {
            (len + raw_end).max(0) as usize
        } else {
            (raw_end).min(len) as usize
        };

        if start >= end {
            return Ok(Value::List(vec![]));
        }
        Ok(Value::List(list[start..end.min(list.len())].to_vec()))
    })
    }
}

// ============================================================================
// _cypher_reverse(val) -> LargeBinary (CypherValue)
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_reverse` UDF for Cypher `reverse()`.
    ///
    /// Handles both strings and lists:
    /// - `reverse("abc")` → `"cba"`
    /// - `reverse([1,2,3])` → `[3,2,1]`
    /// - `reverse(null)` → `null`
    create_cypher_reverse_udf => CypherReverseUdf,
    name: "_cypher_reverse",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::LargeBinary, |vals| {
        if vals.len() != 1 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_reverse(): requires exactly 1 argument".to_string(),
            ));
        }
        match &vals[0] {
            Value::Null => Ok(Value::Null),
            Value::String(s) => Ok(Value::String(s.chars().rev().collect())),
            Value::List(l) => {
                let mut reversed = l.clone();
                reversed.reverse();
                Ok(Value::List(reversed))
            }
            other => Err(datafusion::error::DataFusionError::Execution(format!(
                "_cypher_reverse(): expected string or list, got {:?}",
                other
            ))),
        }
    })
    }
}

// ============================================================================
// _cypher_substring(str, start [, length]) -> Utf8
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_substring` UDF for Cypher `substring()`.
    ///
    /// Uses 0-based indexing (Cypher convention):
    /// - `substring("hello", 1)` → `"ello"`
    /// - `substring("hello", 1, 3)` → `"ell"`
    /// - Any null argument → `null`
    create_cypher_substring_udf => CypherSubstringUdf,
    name: "_cypher_substring",
    signature: Signature::variadic_any(Volatility::Immutable),
    return_type: DataType::Utf8,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::Utf8, |vals| {
        eval_substring(vals).map_err(to_datafusion_err)
    })
    }
}

// ============================================================================
// _cypher_split(str, delimiter) -> LargeBinary (CypherValue list of strings)
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_split` UDF for Cypher `split()`.
    ///
    /// - `split("one,two", ",")` → `["one", "two"]`
    /// - `split(null, ",")` → `null`
    create_cypher_split_udf => CypherSplitUdf,
    name: "_cypher_split",
    signature: Signature::any(2, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::LargeBinary, |vals| {
        crate::expr_eval::eval_split(vals).map_err(to_datafusion_err)
    })
    }
}

// ============================================================================
// _cypher_list_to_cv(list) -> LargeBinary (CypherValue)
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_list_to_cv` UDF.
    ///
    /// Wraps a native Arrow `List<T>` or `LargeList<T>` column as a `LargeBinary`
    /// CypherValue. Used by CASE/coalesce type coercion when branches have mixed
    /// `LargeList<T>` and `LargeBinary` types — since Arrow cannot cast between
    /// those types natively, we route through this UDF instead.
    create_cypher_list_to_cv_udf => CypherListToCvUdf,
    name: "_cypher_list_to_cv",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::LargeBinary, |vals| {
        if vals.len() != 1 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_list_to_cv(): requires exactly 1 argument".to_string(),
            ));
        }
        Ok(vals[0].clone())
    })
    }
}

// ============================================================================
// _cypher_scalar_to_cv(scalar) -> LargeBinary (CypherValue)
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_scalar_to_cv` UDF.
    ///
    /// Converts a native scalar column (Int64, Float64, Utf8, Boolean, etc.) to
    /// CypherValue-encoded LargeBinary. Used when coalesce has mixed native +
    /// LargeBinary args so all branches can be normalized to LargeBinary.
    /// SQL NULLs are preserved as SQL NULLs (not encoded as CypherValue::Null).
    create_cypher_scalar_to_cv_udf => CypherScalarToCvUdf,
    name: "_cypher_scalar_to_cv",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::LargeBinary, |vals| {
        if vals.len() != 1 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_scalar_to_cv(): requires exactly 1 argument".to_string(),
            ));
        }
        Ok(vals[0].clone())
    })
    }
}

// ============================================================================
// _cypher_tail(list) -> LargeBinary (CypherValue)
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_tail` UDF for Cypher `tail()`.
    ///
    /// Returns all elements except the first element of a list.
    /// - `tail([1,2,3])` → `[2,3]`
    /// - `tail([1])` → `[]`
    /// - `tail([])` → `[]`
    /// - `tail(null)` → `null`
    create_cypher_tail_udf => CypherTailUdf,
    name: "_cypher_tail",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::LargeBinary, |vals| {
        if vals.len() != 1 {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_tail(): requires exactly 1 argument".to_string(),
            ));
        }
        match &vals[0] {
            Value::Null => Ok(Value::Null),
            Value::List(l) => {
                if l.is_empty() {
                    Ok(Value::List(vec![]))
                } else {
                    Ok(Value::List(l[1..].to_vec()))
                }
            }
            other => Err(datafusion::error::DataFusionError::Execution(format!(
                "_cypher_tail(): expected list, got {:?}",
                other
            ))),
        }
    })
    }
}

// ============================================================================
// _cypher_head(list) -> LargeBinary (CypherValue)
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_head` UDF for Cypher `head()`.
    ///
    /// Returns the first element of a list. Handles LargeBinary-encoded lists.
    /// - `head([1,2,3])` → `1`
    /// - `head([])` → `null`
    /// - `head(null)` → `null`
    create_cypher_head_udf => CypherHeadUdf,
    name: "head",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::LargeBinary, |vals| {
        if vals.len() != 1 {
            return Err(datafusion::error::DataFusionError::Execution(
                "head(): requires exactly 1 argument".to_string(),
            ));
        }
        match &vals[0] {
            Value::Null => Ok(Value::Null),
            Value::List(l) => Ok(l.first().cloned().unwrap_or(Value::Null)),
            other => Err(datafusion::error::DataFusionError::Execution(format!(
                "head(): expected list, got {:?}",
                other
            ))),
        }
    })
    }
}

// ============================================================================
// _cypher_last(list) -> LargeBinary (CypherValue)
// ============================================================================

cypher_scalar_udf! {
    /// Create the `_cypher_last` UDF for Cypher `last()`.
    ///
    /// Returns the last element of a list. Handles LargeBinary-encoded lists.
    /// - `last([1,2,3])` → `3`
    /// - `last([])` → `null`
    /// - `last(null)` → `null`
    create_cypher_last_udf => CypherLastUdf,
    name: "last",
    signature: Signature::any(1, Volatility::Immutable),
    return_type: DataType::LargeBinary,
    invoke(args) {
    invoke_cypher_udf(args, &DataType::LargeBinary, |vals| {
        if vals.len() != 1 {
            return Err(datafusion::error::DataFusionError::Execution(
                "last(): requires exactly 1 argument".to_string(),
            ));
        }
        match &vals[0] {
            Value::Null => Ok(Value::Null),
            Value::List(l) => Ok(l.last().cloned().unwrap_or(Value::Null)),
            other => Err(datafusion::error::DataFusionError::Execution(format!(
                "last(): expected list, got {:?}",
                other
            ))),
        }
    })
    }
}

/// Compare two lists element-wise using Cypher ordering semantics.
/// Returns None if comparison is undefined (incompatible types).
fn cypher_list_cmp(left: &[Value], right: &[Value]) -> Option<std::cmp::Ordering> {
    let min_len = left.len().min(right.len());
    for i in 0..min_len {
        let cmp = cypher_value_cmp(&left[i], &right[i])?;
        if cmp != std::cmp::Ordering::Equal {
            return Some(cmp);
        }
    }
    // All compared elements are equal; shorter list is "less"
    Some(left.len().cmp(&right.len()))
}

/// Compare two Cypher values for ordering.
/// Returns None if types are incomparable.
fn cypher_value_cmp(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
    match (a, b) {
        (Value::Null, Value::Null) => Some(std::cmp::Ordering::Equal),
        (Value::Null, _) | (_, Value::Null) => None,
        // Numbers by exact value; an integer is never widened to `f64`.
        (Value::Int(_) | Value::Float(_), Value::Int(_) | Value::Float(_)) => {
            crate::expr_eval::cypher_numeric_cmp(a, b).flatten()
        }
        (Value::String(l), Value::String(r)) => Some(l.cmp(r)),
        (Value::Bool(l), Value::Bool(r)) => Some(l.cmp(r)),
        (Value::List(l), Value::List(r)) => cypher_list_cmp(l, r),
        // Temporals compare by their numeric representation, matching
        // `expr_eval::cypher_partial_cmp`. Without this arm they fell through to
        // `_ => None`, so a list of dates was incomparable on the UDF path only.
        // Mismatched temporal types and Durations still yield `None`.
        (Value::Temporal(l), Value::Temporal(r)) => crate::expr_eval::temporal_partial_cmp(l, r),
        _ => None, // Incomparable types
    }
}

// ============================================================================
// CypherInteger Scalar UDF
// ============================================================================

/// Scalar UDF that reads a Cypher value as an Int64 integer.
///
/// The integer twin of `_cypher_number`, for a Cypher-value column brought to
/// an Int64 column. Reading it as a Float64 and casting rounded every integer
/// above 2^53: `9007199254740993` became `9007199254740992`. An integer is
/// kept exactly; a float is truncated, as the cast it replaces did; NULL stays
/// NULL; anything else is an error.
struct CypherIntegerUdf {
    signature: Signature,
}

impl_udf_eq_hash!(CypherIntegerUdf);

impl std::fmt::Debug for CypherIntegerUdf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CypherIntegerUdf").finish()
    }
}

impl ScalarUDFImpl for CypherIntegerUdf {
    fn name(&self) -> &str {
        "_cypher_integer"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Int64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_integer requires exactly 1 argument".into(),
            ));
        };
        match arg {
            ColumnarValue::Scalar(scalar) => {
                let ints = integers_of(&scalar.to_array_of_size(1)?)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &ints, 0,
                )?))
            }
            ColumnarValue::Array(arr) => Ok(ColumnarValue::Array(integers_of(arr)?)),
        }
    }
}

/// Reads every cell of `arr` as an Int64: see [`CypherIntegerUdf`].
fn integers_of(arr: &ArrayRef) -> DFResult<ArrayRef> {
    let fail = |what: String| {
        datafusion::error::DataFusionError::Execution(format!("cannot read {what} as an integer"))
    };
    let Some(lb) = arr.as_any().downcast_ref::<LargeBinaryArray>() else {
        return Ok(arrow::compute::cast(arr, &DataType::Int64)?);
    };
    let mut builder = arrow::array::Int64Builder::with_capacity(lb.len());
    for i in 0..lb.len() {
        if lb.is_null(i) {
            builder.append_null();
            continue;
        }
        match uni_common::cypher_value_codec::decode(lb.value(i))
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?
        {
            Value::Null => builder.append_null(),
            Value::Int(n) => builder.append_value(n),
            Value::Float(f) => match uni_common::f64_to_exact_i64(f.trunc()) {
                Some(n) => builder.append_value(n),
                None => return Err(fail(format!("the float {f}"))),
            },
            other => return Err(fail(crate::cypher_sum::describe(&other))),
        }
    }
    Ok(Arc::new(builder.finish()))
}

/// Create the `_cypher_integer` ScalarUDF: a Cypher value read as an Int64
/// integer, exactly for an integer, NULL kept, anything else an error.
pub fn cypher_integer_udf() -> datafusion::logical_expr::ScalarUDF {
    ScalarUDF::from(CypherIntegerUdf {
        signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
    })
}

// ============================================================================
// CypherNumber Scalar UDF
// ============================================================================

/// Scalar UDF that reads a value as a Float64 number and refuses anything else.
///
/// It replaced `_cypher_to_float64`, which turned a value that is not a
/// number into NULL: a Locy FOLD `SUM` over strings or durations summed to 0,
/// and `ceil('x')` or `sqrt(duration)` answered NULL. This one keeps NULL as
/// NULL, reads every number, and fails on the rest, as the row evaluator's
/// math functions do.
struct CypherNumberUdf {
    signature: Signature,
}

impl_udf_eq_hash!(CypherNumberUdf);

impl std::fmt::Debug for CypherNumberUdf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CypherNumberUdf").finish()
    }
}

impl ScalarUDFImpl for CypherNumberUdf {
    fn name(&self) -> &str {
        "_cypher_number"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Float64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_number requires exactly 1 argument".into(),
            ));
        };
        match arg {
            ColumnarValue::Scalar(scalar) => {
                let numbers = numbers_of(&scalar.to_array_of_size(1)?)?;
                Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                    &numbers, 0,
                )?))
            }
            ColumnarValue::Array(arr) => Ok(ColumnarValue::Array(numbers_of(arr)?)),
        }
    }
}

/// Reads every cell of `arr` as a Float64 number: NULL stays NULL, and a
/// non-null cell that is not a number is an error.
fn numbers_of(arr: &ArrayRef) -> DFResult<ArrayRef> {
    let not_a_number = |what: String| {
        datafusion::error::DataFusionError::Execution(format!("cannot read {what} as a number"))
    };
    match arr.data_type() {
        DataType::LargeBinary => {
            let lb = arr
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .ok_or_else(|| not_a_number("a malformed Cypher value".into()))?;
            let mut builder = arrow::array::Float64Builder::with_capacity(lb.len());
            for i in 0..lb.len() {
                if lb.is_null(i) {
                    builder.append_null();
                    continue;
                }
                if let Some(f) = cv_bytes_as_f64(lb.value(i)) {
                    builder.append_value(f);
                    continue;
                }
                match uni_common::cypher_value_codec::decode(lb.value(i))
                    .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?
                {
                    Value::Null => builder.append_null(),
                    Value::Int(n) => builder.append_value(n as f64),
                    Value::Float(f) => builder.append_value(f),
                    other => return Err(not_a_number(crate::cypher_sum::describe(&other))),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Float64 => Ok(Arc::clone(arr)),
        dt if dt.is_numeric() => Ok(arrow::compute::cast(arr, &DataType::Float64)?),
        // A `Null` array's cells are all NULL, though its null count is 0.
        _ if arr.logical_null_count() == arr.len() => {
            Ok(arrow::array::new_null_array(&DataType::Float64, arr.len()))
        }
        dt => Err(not_a_number(format!("a value of type {dt}"))),
    }
}

/// Create the `_cypher_number` ScalarUDF: a value read as a Float64 number,
/// NULL kept, anything else an error.
pub fn cypher_number_udf() -> datafusion::logical_expr::ScalarUDF {
    ScalarUDF::from(CypherNumberUdf {
        signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
    })
}

/// Wrap a DataFusion expression with the `_cypher_number` UDF: the argument
/// of a numeric function or aggregate, read as a Float64 number.
pub fn cypher_number_expr(arg: datafusion::logical_expr::Expr) -> datafusion::logical_expr::Expr {
    datafusion::logical_expr::Expr::ScalarFunction(
        datafusion::logical_expr::expr::ScalarFunction::new_udf(
            Arc::new(cypher_number_udf()),
            vec![arg],
        ),
    )
}

// ============================================================================
// Cypher-aware Min/Max UDAFs
// ============================================================================

/// Orders two Cypher values as `ORDER BY` does.
///
/// `min` and `max`, in Cypher and in a Locy FOLD, follow Cypher's
/// orderability, the order `ORDER BY` sorts by, so they compare the values'
/// sort keys ([`encode_cypher_sort_key`]): one definition for all three. A
/// hand-written comparison here ranked temporal values all equal, so `min` /
/// `max` over dates or durations kept whichever value came first.
///
/// # Examples
///
/// ```
/// use std::cmp::Ordering;
/// use uni_common::Value;
/// use uni_query_functions::df_udfs::cypher_value_order;
///
/// assert_eq!(cypher_value_order(&Value::Int(-1), &Value::Int(1)), Ordering::Less);
/// assert_eq!(
///     cypher_value_order(&Value::String("aa".into()), &Value::String("b".into())),
///     Ordering::Less
/// );
/// ```
#[must_use]
pub fn cypher_value_order(a: &Value, b: &Value) -> std::cmp::Ordering {
    encode_cypher_sort_key(a).cmp(&encode_cypher_sort_key(b))
}

/// Decode a LargeBinary scalar into a Value.
///
/// Returns `Err` rather than `Value::Null` on an undecodable payload. The old
/// `unwrap_or(Value::Null)` was indistinguishable from a genuinely null cell:
/// `CypherMinMaxAccumulator::accumulate` opens with `if val.is_null() {
/// return; }`, so a corrupt row was silently dropped from the aggregate — and
/// if every row failed, the group answered NULL over a column that had values.
///
/// # Errors
///
/// [`datafusion::error::DataFusionError::Execution`] if the bytes do not
/// decode as a CypherValue.
fn scalar_binary_to_value(bytes: &[u8]) -> DFResult<Value> {
    uni_common::cypher_value_codec::decode(bytes).map_err(|e| cv_decode_error(&e))
}

use datafusion::logical_expr::{Accumulator as DfAccumulator, AggregateUDF, AggregateUDFImpl};

/// Custom UDAF for Cypher-aware min/max on LargeBinary columns.
#[derive(Debug, Clone)]
struct CypherMinMaxUdaf {
    name: String,
    signature: Signature,
    is_max: bool,
}

impl CypherMinMaxUdaf {
    fn new(is_max: bool) -> Self {
        let name = if is_max { "_cypher_max" } else { "_cypher_min" };
        Self {
            name: name.to_string(),
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
            is_max,
        }
    }
}

impl PartialEq for CypherMinMaxUdaf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for CypherMinMaxUdaf {}

impl Hash for CypherMinMaxUdaf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl AggregateUDFImpl for CypherMinMaxUdaf {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, args: &[DataType]) -> DFResult<DataType> {
        // The input's type where `evaluate` produces it, a Cypher value
        // otherwise. It promised the input type for every input, so over a
        // `Timestamp` or `Int32` argument `evaluate`'s `LargeBinary` met a
        // schema that said otherwise and the query failed.
        Ok(match args.first() {
            Some(
                t @ (DataType::Int64
                | DataType::UInt64
                | DataType::Float64
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Boolean),
            ) => t.clone(),
            _ => DataType::LargeBinary,
        })
    }
    fn accumulator(
        &self,
        acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> DFResult<Box<dyn DfAccumulator>> {
        // A raw `DataType::Bytes` input column (`uni_raw_bytes=true`) holds verbatim
        // bytes, not tagged CypherValue payloads; honor the #93/#100 marker so
        // `update_batch` reads the input directly instead of mis-decoding via the
        // codec (which reads byte[0] as a type tag). State/merge stay in tagged
        // space (see `merge_batch`). (#100 follow-up)
        let raw_bytes = acc_args
            .expr_fields
            .first()
            .and_then(|field| field.metadata().get("uni_raw_bytes"))
            .is_some_and(|v| v == "true");
        Ok(Box::new(CypherMinMaxAccumulator {
            current: None,
            is_max: self.is_max,
            return_type: acc_args.return_field.data_type().clone(),
            raw_bytes,
        }))
    }
    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> DFResult<Vec<Arc<arrow::datatypes::Field>>> {
        Ok(vec![Arc::new(arrow::datatypes::Field::new(
            args.name,
            DataType::LargeBinary,
            true,
        ))])
    }
}

#[derive(Debug)]
struct CypherMinMaxAccumulator {
    current: Option<Value>,
    is_max: bool,
    return_type: DataType,
    /// Input column is a raw `DataType::Bytes` column (`uni_raw_bytes=true`).
    raw_bytes: bool,
}

impl CypherMinMaxAccumulator {
    /// Folds one decoded value into the running min/max.
    fn accumulate(&mut self, val: Value) {
        if val.is_null() {
            return;
        }
        self.current = Some(match self.current.take() {
            None => val,
            Some(cur) => {
                let ord = cypher_value_order(&val, &cur);
                if (self.is_max && ord == std::cmp::Ordering::Greater)
                    || (!self.is_max && ord == std::cmp::Ordering::Less)
                {
                    val
                } else {
                    cur
                }
            }
        });
    }
}

impl DfAccumulator for CypherMinMaxAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        let arr = &values[0];
        match arr.data_type() {
            DataType::LargeBinary => {
                let lb = arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
                for i in 0..lb.len() {
                    if lb.is_null(i) {
                        continue;
                    }
                    // Raw `Bytes` columns bypass the tagged codec; all other
                    // `LargeBinary` inputs are CypherValue-encoded.
                    let val = if self.raw_bytes {
                        Value::Bytes(lb.value(i).to_vec())
                    } else {
                        scalar_binary_to_value(lb.value(i))?
                    };
                    self.accumulate(val);
                }
            }
            _ => {
                // For non-LargeBinary inputs, decode via ScalarValue
                for i in 0..arr.len() {
                    if arr.is_null(i) {
                        continue;
                    }
                    let sv = ScalarValue::try_from_array(arr, i).map_err(|e| {
                        datafusion::error::DataFusionError::Execution(e.to_string())
                    })?;
                    self.accumulate(scalar_to_value(&sv)?);
                }
            }
        }
        Ok(())
    }
    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        match &self.current {
            None => {
                // Return null of the declared return type
                ScalarValue::try_from(&self.return_type)
                    .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
            }
            Some(val) => {
                // For LargeBinary return type, encode as CypherValue bytes
                if matches!(self.return_type, DataType::LargeBinary) {
                    let bytes = uni_common::cypher_value_codec::encode(val);
                    return Ok(ScalarValue::LargeBinary(Some(bytes)));
                }
                // For concrete types, convert the Value to the matching ScalarValue
                match val {
                    Value::Int(i) => match &self.return_type {
                        DataType::Int64 => Ok(ScalarValue::Int64(Some(*i))),
                        DataType::UInt64 => Ok(ScalarValue::UInt64(Some(*i as u64))),
                        _ => {
                            let bytes = uni_common::cypher_value_codec::encode(val);
                            Ok(ScalarValue::LargeBinary(Some(bytes)))
                        }
                    },
                    Value::Float(f) => match &self.return_type {
                        DataType::Float64 => Ok(ScalarValue::Float64(Some(*f))),
                        _ => {
                            let bytes = uni_common::cypher_value_codec::encode(val);
                            Ok(ScalarValue::LargeBinary(Some(bytes)))
                        }
                    },
                    Value::String(s) => match &self.return_type {
                        DataType::Utf8 => Ok(ScalarValue::Utf8(Some(s.clone()))),
                        DataType::LargeUtf8 => Ok(ScalarValue::LargeUtf8(Some(s.clone()))),
                        _ => {
                            let bytes = uni_common::cypher_value_codec::encode(val);
                            Ok(ScalarValue::LargeBinary(Some(bytes)))
                        }
                    },
                    Value::Bool(b) => match &self.return_type {
                        DataType::Boolean => Ok(ScalarValue::Boolean(Some(*b))),
                        _ => {
                            let bytes = uni_common::cypher_value_codec::encode(val);
                            Ok(ScalarValue::LargeBinary(Some(bytes)))
                        }
                    },
                    _ => {
                        // For complex types (List, Map, etc.), always encode as CypherValue
                        let bytes = uni_common::cypher_value_codec::encode(val);
                        Ok(ScalarValue::LargeBinary(Some(bytes)))
                    }
                }
            }
        }
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.current.as_ref().map_or(0, |_| 64)
    }
    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        // Partial states are always CypherValue-tagged (produced by `evaluate`),
        // never raw `Bytes` — decode them with the codec regardless of the
        // `raw_bytes` input flag.
        let arr = &states[0];
        if let Some(lb) = arr.as_any().downcast_ref::<LargeBinaryArray>() {
            for i in 0..lb.len() {
                if lb.is_null(i) {
                    continue;
                }
                self.accumulate(scalar_binary_to_value(lb.value(i))?);
            }
        }
        Ok(())
    }
}

pub fn create_cypher_min_udaf() -> AggregateUDF {
    AggregateUDF::from(CypherMinMaxUdaf::new(false))
}

pub fn create_cypher_max_udaf() -> AggregateUDF {
    AggregateUDF::from(CypherMinMaxUdaf::new(true))
}

// ============================================================================
// Cypher-aware SUM UDAF
// ============================================================================

/// Cypher `sum` (`_cypher_sum`) or `avg` (`_cypher_avg`) over any input type.
///
/// Both fold into a [`crate::cypher_sum::CypherSum`], so they take numbers or
/// durations and reject anything else, and an integer `sum` stays an integer.
/// The result is CypherValue-encoded `LargeBinary`. Every `sum` but one over
/// a float column comes here (DataFusion's own wraps an integer overflow), and
/// every `avg` but one over a numeric column.
#[derive(Debug, Clone)]
struct CypherSumUdaf {
    signature: Signature,
    avg: bool,
}

impl CypherSumUdaf {
    fn new(avg: bool) -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
            avg,
        }
    }
}

impl PartialEq for CypherSumUdaf {
    fn eq(&self, other: &Self) -> bool {
        self.signature == other.signature && self.avg == other.avg
    }
}

impl Eq for CypherSumUdaf {}

impl Hash for CypherSumUdaf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl AggregateUDFImpl for CypherSumUdaf {
    fn name(&self) -> &str {
        if self.avg {
            "_cypher_avg"
        } else {
            "_cypher_sum"
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        // CypherValue-encoded: an Int, a Float or a Duration.
        Ok(DataType::LargeBinary)
    }
    fn groups_accumulator_supported(
        &self,
        args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> bool {
        !args.is_distinct
    }
    fn create_groups_accumulator(
        &self,
        _args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> DFResult<Box<dyn datafusion::logical_expr::GroupsAccumulator>> {
        Ok(Box::new(CypherSumGroupsAccumulator::new(self.avg)))
    }
    fn accumulator(
        &self,
        _acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> DFResult<Box<dyn DfAccumulator>> {
        Ok(Box::new(CypherSumAccumulator {
            total: crate::cypher_sum::CypherSum::Empty,
            count: 0,
            avg: self.avg,
        }))
    }
    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> DFResult<Vec<Arc<arrow::datatypes::Field>>> {
        Ok(vec![
            Arc::new(arrow::datatypes::Field::new(
                format!("{}_total", args.name),
                DataType::LargeBinary,
                true,
            )),
            Arc::new(arrow::datatypes::Field::new(
                format!("{}_count", args.name),
                DataType::UInt64,
                true,
            )),
        ])
    }
}

#[derive(Debug)]
struct CypherSumAccumulator {
    total: crate::cypher_sum::CypherSum,
    /// Non-null values added, the divisor of `avg`.
    count: u64,
    avg: bool,
}

fn sum_error(e: anyhow::Error) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::Execution(e.to_string())
}

/// Adds row `i` of `arr`, which is not null, to `total`.
///
/// Returns whether a value was added: a Cypher-value NULL is skipped and not
/// counted, as an Arrow null is.
fn add_sum_cell(
    total: &mut crate::cypher_sum::CypherSum,
    arr: &ArrayRef,
    i: usize,
) -> DFResult<bool> {
    use uni_common::cypher_value_codec::{TAG_FLOAT, TAG_INT, decode_float, decode_int, peek_tag};
    let added = match arr.data_type() {
        DataType::LargeBinary => {
            let bytes = arr
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(i);
            match peek_tag(bytes) {
                Some(TAG_INT) => match decode_int(bytes).map_err(|e| cv_decode_error(&e))? {
                    Some(v) => total.add_int(v).map(|()| true),
                    None => Ok(false),
                },
                Some(TAG_FLOAT) => match decode_float(bytes).map_err(|e| cv_decode_error(&e))? {
                    Some(v) => total.add_float(v).map(|()| true),
                    None => Ok(false),
                },
                _ => {
                    let value = uni_common::cypher_value_codec::decode(bytes)
                        .map_err(|e| cv_decode_error(&e))?;
                    let present = !value.is_null();
                    total.add(&value).map(|()| present)
                }
            }
        }
        DataType::Int64 => {
            let v = arr.as_any().downcast_ref::<Int64Array>().unwrap().value(i);
            total.add_int(v).map(|()| true)
        }
        // Above i64::MAX an unsigned value cannot be an integer total: it
        // continues as a float, as an overflowing sum does, never wrapping.
        DataType::UInt64 => {
            let v = arr.as_any().downcast_ref::<UInt64Array>().unwrap().value(i);
            match i64::try_from(v) {
                Ok(v) => total.add_int(v),
                Err(_) => total.add_float(v as f64),
            }
            .map(|()| true)
        }
        DataType::Float64 => {
            let v = arr
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(i);
            total.add_float(v).map(|()| true)
        }
        // Any other type through its Cypher value: a narrower number or an
        // interval is added, a string or a boolean is an error.
        _ => {
            let value = scalar_to_value(&ScalarValue::try_from_array(arr, i)?)?;
            let present = !value.is_null();
            total.add(&value).map(|()| present)
        }
    };
    added.map_err(sum_error)
}

impl CypherSumAccumulator {
    /// Adds one non-null cell of `arr`.
    fn add_cell(&mut self, arr: &ArrayRef, i: usize) -> DFResult<()> {
        if add_sum_cell(&mut self.total, arr, i)? {
            self.count += 1;
        }
        Ok(())
    }
}

impl DfAccumulator for CypherSumAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        let arr = &values[0];
        for i in 0..arr.len() {
            if !arr.is_null(i) {
                self.add_cell(arr, i)?;
            }
        }
        Ok(())
    }
    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        // `sum` over nothing is 0, as in Cypher, not NULL; `avg` over
        // nothing is NULL.
        let val = if self.avg {
            self.total.avg(self.count)
        } else {
            self.total.sum()
        };
        Ok(ScalarValue::LargeBinary(if val.is_null() {
            None
        } else {
            Some(uni_common::cypher_value_codec::encode(&val))
        }))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        let total = self.total.to_state();
        Ok(vec![
            ScalarValue::LargeBinary(if total.is_null() {
                None
            } else {
                Some(uni_common::cypher_value_codec::encode(&total))
            }),
            ScalarValue::UInt64(Some(self.count)),
        ])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        let totals = states[0]
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        let counts = states[1].as_any().downcast_ref::<UInt64Array>().unwrap();
        for i in 0..totals.len() {
            if !counts.is_null(i) {
                self.count += counts.value(i);
            }
            if totals.is_null(i) {
                continue;
            }
            let value = uni_common::cypher_value_codec::decode(totals.value(i))
                .map_err(|e| cv_decode_error(&e))?;
            let partial = crate::cypher_sum::CypherSum::from_state(&value).map_err(sum_error)?;
            self.total.merge(&partial).map_err(sum_error)?;
        }
        Ok(())
    }
}

/// The grouped form of [`CypherSumAccumulator`]: one [`CypherSum`] and count
/// per group, so a `GROUP BY` sum adds each row in place instead of through a
/// boxed accumulator per group.
///
/// A typed integer column comes here, not to DataFusion's `sum`, which wraps
/// on overflow: each group stays an exact integer and continues as a float
/// once it leaves the 64-bit range, as Cypher's `sum` does.
///
/// [`CypherSum`]: crate::cypher_sum::CypherSum
#[derive(Debug)]
struct CypherSumGroupsAccumulator {
    totals: Vec<crate::cypher_sum::CypherSum>,
    /// Non-null values added per group, the divisor of `avg`.
    counts: Vec<u64>,
    avg: bool,
}

impl CypherSumGroupsAccumulator {
    fn new(avg: bool) -> Self {
        Self {
            totals: Vec::new(),
            counts: Vec::new(),
            avg,
        }
    }

    fn grow(&mut self, total_num_groups: usize) {
        if self.totals.len() < total_num_groups {
            self.totals
                .resize(total_num_groups, crate::cypher_sum::CypherSum::Empty);
            self.counts.resize(total_num_groups, 0);
        }
    }
}

/// Whether row `i` passes the aggregate's `FILTER`, when it has one.
fn passes_filter(opt_filter: Option<&BooleanArray>, i: usize) -> bool {
    opt_filter.is_none_or(|f| f.is_valid(i) && f.value(i))
}

impl datafusion::logical_expr::GroupsAccumulator for CypherSumGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.grow(total_num_groups);
        let arr = &values[0];
        let all_rows = arr.null_count() == 0 && opt_filter.is_none();
        // The common typed cases read the column once, outside the row loop.
        match arr.data_type() {
            DataType::Int64 => {
                let ints = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                for (i, &g) in group_indices.iter().enumerate() {
                    if all_rows || (ints.is_valid(i) && passes_filter(opt_filter, i)) {
                        self.totals[g].add_int(ints.value(i)).map_err(sum_error)?;
                        self.counts[g] += 1;
                    }
                }
            }
            DataType::Float64 => {
                let floats = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                for (i, &g) in group_indices.iter().enumerate() {
                    if all_rows || (floats.is_valid(i) && passes_filter(opt_filter, i)) {
                        self.totals[g]
                            .add_float(floats.value(i))
                            .map_err(sum_error)?;
                        self.counts[g] += 1;
                    }
                }
            }
            _ => {
                for (i, &g) in group_indices.iter().enumerate() {
                    if arr.is_valid(i)
                        && passes_filter(opt_filter, i)
                        && add_sum_cell(&mut self.totals[g], arr, i)?
                    {
                        self.counts[g] += 1;
                    }
                }
            }
        }
        Ok(())
    }

    fn evaluate(&mut self, emit_to: datafusion::logical_expr::EmitTo) -> DFResult<ArrayRef> {
        let totals = emit_to.take_needed(&mut self.totals);
        let counts = emit_to.take_needed(&mut self.counts);
        let mut out =
            arrow::array::LargeBinaryBuilder::with_capacity(totals.len(), totals.len() * 9);
        for (total, count) in totals.iter().zip(counts) {
            // `sum` over nothing is 0, `avg` over nothing NULL, as the
            // ungrouped accumulator answers.
            let value = if self.avg {
                total.avg(count)
            } else {
                total.sum()
            };
            if value.is_null() {
                out.append_null();
            } else {
                out.append_value(uni_common::cypher_value_codec::encode(&value));
            }
        }
        Ok(Arc::new(out.finish()))
    }

    fn state(&mut self, emit_to: datafusion::logical_expr::EmitTo) -> DFResult<Vec<ArrayRef>> {
        let totals = emit_to.take_needed(&mut self.totals);
        let counts = emit_to.take_needed(&mut self.counts);
        let mut out =
            arrow::array::LargeBinaryBuilder::with_capacity(totals.len(), totals.len() * 9);
        for total in &totals {
            let state = total.to_state();
            if state.is_null() {
                out.append_null();
            } else {
                out.append_value(uni_common::cypher_value_codec::encode(&state));
            }
        }
        Ok(vec![
            Arc::new(out.finish()),
            Arc::new(UInt64Array::from(counts)),
        ])
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> DFResult<()> {
        self.grow(total_num_groups);
        let totals = values[0]
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        let counts = values[1].as_any().downcast_ref::<UInt64Array>().unwrap();
        for (i, &g) in group_indices.iter().enumerate() {
            if !passes_filter(opt_filter, i) {
                continue;
            }
            if counts.is_valid(i) {
                self.counts[g] += counts.value(i);
            }
            if totals.is_null(i) {
                continue;
            }
            let value = uni_common::cypher_value_codec::decode(totals.value(i))
                .map_err(|e| cv_decode_error(&e))?;
            let partial = crate::cypher_sum::CypherSum::from_state(&value).map_err(sum_error)?;
            self.totals[g].merge(&partial).map_err(sum_error)?;
        }
        Ok(())
    }

    fn size(&self) -> usize {
        self.totals.capacity() * std::mem::size_of::<crate::cypher_sum::CypherSum>()
            + self.counts.capacity() * std::mem::size_of::<u64>()
    }
}

/// Cypher `sum` (`_cypher_sum`) over numbers or durations, in any column type.
///
/// An integer sum stays an integer; any other value is a type error. The
/// result is CypherValue-encoded `LargeBinary`.
pub fn create_cypher_sum_udaf() -> AggregateUDF {
    AggregateUDF::from(CypherSumUdaf::new(false))
}

/// Cypher `avg` (`_cypher_avg`) over numbers or durations, in any column type.
///
/// Any other value is a type error. The result is CypherValue-encoded
/// `LargeBinary`.
pub fn create_cypher_avg_udaf() -> AggregateUDF {
    AggregateUDF::from(CypherSumUdaf::new(true))
}

// ============================================================================
// DISTINCT over any aggregate
// ============================================================================

/// `AGG(DISTINCT ...)` for an aggregate that does not implement DISTINCT.
///
/// DataFusion passes DISTINCT to an aggregate as `AccumulatorArgs::is_distinct`
/// and leaves it to the accumulator: its own `sum`, `count`, `avg`, `min` and
/// `max` honour it, but an aggregate that ignores the flag silently folds every
/// row. Cypher's `sum` over a dynamically typed column did, so
/// `sum(DISTINCT e.w)` summed duplicates. This wrapper keeps the set of
/// distinct argument tuples and folds them through the wrapped aggregate when
/// it evaluates, so DISTINCT holds for any aggregate, including a plugin's.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DistinctUdaf {
    inner: AggregateUDF,
    name: String,
}

impl AggregateUDFImpl for DistinctUdaf {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        self.inner.signature()
    }
    fn return_type(&self, args: &[DataType]) -> DFResult<DataType> {
        self.inner.return_type(args)
    }
    fn return_field(
        &self,
        args: &[arrow::datatypes::FieldRef],
    ) -> DFResult<arrow::datatypes::FieldRef> {
        self.inner.return_field(args)
    }
    fn accumulator(
        &self,
        acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> DFResult<Box<dyn DfAccumulator>> {
        let arg_types = acc_args
            .expr_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        // A raw `Bytes` column shares `LargeBinary` with CypherValue but holds
        // verbatim bytes, which have no numeric equivalence to apply.
        let cypher_values = acc_args
            .expr_fields
            .iter()
            .map(|f| {
                f.data_type() == &DataType::LargeBinary
                    && !f
                        .metadata()
                        .get("uni_raw_bytes")
                        .is_some_and(|v| v == "true")
            })
            .collect();
        Ok(Box::new(DistinctAccumulator {
            inner: self.inner.accumulator(acc_args)?,
            arg_types,
            cypher_values,
            order: Vec::new(),
            seen: std::collections::HashSet::new(),
            fed: false,
        }))
    }
    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> DFResult<Vec<Arc<arrow::datatypes::Field>>> {
        Ok(args
            .input_fields
            .iter()
            .enumerate()
            .map(|(i, field)| {
                Arc::new(arrow::datatypes::Field::new(
                    format!("{}_distinct_{i}", args.name),
                    DataType::List(Arc::new(arrow::datatypes::Field::new(
                        "item",
                        field.data_type().clone(),
                        true,
                    ))),
                    true,
                ))
            })
            .collect())
    }
}

/// The distinct argument tuples of one group, folded by `inner` on evaluate.
#[derive(Debug)]
struct DistinctAccumulator {
    inner: Box<dyn DfAccumulator>,
    arg_types: Vec<DataType>,
    /// Per argument, whether it is a CypherValue column.
    cypher_values: Vec<bool>,
    /// Distinct tuples in first-seen order, so a float sum is deterministic.
    /// Each is the first tuple of its equivalence class, as it arrived.
    order: Vec<Vec<ScalarValue>>,
    /// The equivalence keys ([`DistinctAccumulator::equivalence_key`]) of
    /// the tuples in `order`.
    seen: std::collections::HashSet<Vec<ScalarValue>>,
    /// Whether `inner` has been fed the set; it is fed once, on evaluate.
    fed: bool,
}

impl DistinctAccumulator {
    fn insert(&mut self, tuple: Vec<ScalarValue>) -> DFResult<()> {
        if self.fed {
            return Err(datafusion::error::DataFusionError::Internal(
                "DISTINCT aggregate updated after it was evaluated".to_string(),
            ));
        }
        if self.seen.insert(self.equivalence_key(&tuple)) {
            self.order.push(tuple);
        }
        Ok(())
    }

    /// The tuple with each value replaced by its Cypher equivalence class.
    ///
    /// DISTINCT keeps one value per class of equal values, and `1 = 1.0`, as
    /// `-0.0 = 0.0`; every NaN is one value. The tuple was compared as its
    /// scalars, so `1` and `1.0` (two CypherValue encodings) were two values
    /// and `sum(DISTINCT x)` over `[1.0, 1]` was `2.0`. The class decides
    /// membership only: the tuple kept is the first one seen, as
    /// `RETURN DISTINCT` keeps it.
    fn equivalence_key(&self, tuple: &[ScalarValue]) -> Vec<ScalarValue> {
        tuple
            .iter()
            .zip(&self.cypher_values)
            .map(|(value, &cypher_value)| match value {
                ScalarValue::LargeBinary(Some(bytes)) if cypher_value => {
                    canonical_cypher_value_key(bytes)
                        .map_or_else(|| value.clone(), |c| ScalarValue::LargeBinary(Some(c)))
                }
                ScalarValue::Float64(Some(f)) => ScalarValue::Float64(Some(canonical_float(*f))),
                ScalarValue::Float32(Some(f)) => {
                    ScalarValue::Float32(Some(canonical_float(f64::from(*f)) as f32))
                }
                other => other.clone(),
            })
            .collect()
    }

    /// Column `i` of the distinct tuples.
    fn column(&self, i: usize) -> DFResult<ArrayRef> {
        if self.order.is_empty() {
            return Ok(arrow_array::new_empty_array(&self.arg_types[i]));
        }
        ScalarValue::iter_to_array(self.order.iter().map(|t| t[i].clone()))
    }
}

impl DfAccumulator for DistinctAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        let rows = values.first().map_or(0, |a| a.len());
        for row in 0..rows {
            let tuple = values
                .iter()
                .map(|a| ScalarValue::try_from_array(a, row))
                .collect::<DFResult<Vec<_>>>()?;
            self.insert(tuple)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        if !self.fed {
            let columns = (0..self.arg_types.len())
                .map(|i| self.column(i))
                .collect::<DFResult<Vec<_>>>()?;
            self.inner.update_batch(&columns)?;
            self.fed = true;
        }
        self.inner.evaluate()
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.inner.size()
            + self
                .order
                .iter()
                .flatten()
                .map(ScalarValue::size)
                .sum::<usize>()
                * 2
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        (0..self.arg_types.len())
            .map(|i| {
                let values: Vec<ScalarValue> = self.order.iter().map(|t| t[i].clone()).collect();
                Ok(ScalarValue::List(ScalarValue::new_list_nullable(
                    &values,
                    &self.arg_types[i],
                )))
            })
            .collect()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        use arrow::array::AsArray;
        let Some(first) = states.first() else {
            return Ok(());
        };
        for row in 0..first.len() {
            if first.is_null(row) {
                continue;
            }
            let lists: Vec<ArrayRef> = states
                .iter()
                .map(|s| s.as_list::<i32>().value(row))
                .collect();
            for j in 0..lists[0].len() {
                let tuple = lists
                    .iter()
                    .map(|l| ScalarValue::try_from_array(l, j))
                    .collect::<DFResult<Vec<_>>>()?;
                self.insert(tuple)?;
            }
        }
        Ok(())
    }
}

/// `inner` with DISTINCT applied to its arguments.
///
/// Keeps the set of distinct argument tuples and folds them through `inner`
/// when it evaluates, so DISTINCT holds even for an aggregate that ignores
/// DataFusion's `is_distinct` flag.
pub fn distinct_udaf(inner: AggregateUDF) -> AggregateUDF {
    let name = format!("{}_distinct", inner.name());
    AggregateUDF::from(DistinctUdaf { inner, name })
}

// ============================================================================
// Cypher-aware COLLECT UDAF
// ============================================================================

/// Encoded size above which a collected list is interned rather than carried
/// inline.
///
/// The criterion is bytes, not element count, because bytes are what gets
/// copied: interning costs one registry insert per group and saves
/// `encoded_len - 9` bytes on every row the list is carried onto. An element
/// count is a poor proxy for that — twenty entities is ~6 KB (LDBC IC3, whose
/// list a 32-element threshold skipped entirely) while thirty-two small
/// integers is ~160 bytes. Below this the list stays on the path it has always
/// taken, which bounds what this change can regress.
const COLLECT_INTERN_MIN_BYTES: usize = 1024;

/// Custom UDAF for Cypher collect() that filters nulls and returns [] (not null)
/// when all inputs are null.
#[derive(Debug, Clone)]
struct CypherCollectUdaf {
    signature: Signature,
    /// Scope owning anything this aggregate interns; `None` disables interning.
    scope: Option<Arc<HandleScope>>,
}

impl CypherCollectUdaf {
    fn new(scope: Option<Arc<HandleScope>>) -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(1), Volatility::Immutable),
            scope,
        }
    }
}

impl PartialEq for CypherCollectUdaf {
    fn eq(&self, other: &Self) -> bool {
        self.signature == other.signature
    }
}

impl Eq for CypherCollectUdaf {}

impl Hash for CypherCollectUdaf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl AggregateUDFImpl for CypherCollectUdaf {
    fn name(&self) -> &str {
        "_cypher_collect"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::LargeBinary)
    }
    fn accumulator(
        &self,
        acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> DFResult<Box<dyn DfAccumulator>> {
        // `Bytes`, `CypherValue`, and `Duration` all map to Arrow `LargeBinary`.
        // A raw-`Bytes` column carries the `uni_raw_bytes=true` field-metadata
        // marker (stamped at scan time by `property_field`); honor it here so the
        // accumulator materializes raw bytes verbatim instead of feeding them to
        // the tagged CypherValue codec, which would read byte[0] as a type tag and
        // drop the value. This is the collect() analogue of the #93 scalar fix (#100).
        let raw_bytes = acc_args
            .expr_fields
            .first()
            .and_then(|field| field.metadata().get("uni_raw_bytes"))
            .is_some_and(|v| v == "true");
        Ok(Box::new(CypherCollectAccumulator {
            seen: std::collections::HashSet::new(),
            values: Vec::new(),
            distinct: acc_args.is_distinct,
            raw_bytes,
            scope: self.scope.clone(),
        }))
    }
    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> DFResult<Vec<Arc<arrow::datatypes::Field>>> {
        Ok(vec![Arc::new(arrow::datatypes::Field::new(
            args.name,
            DataType::LargeBinary,
            true,
        ))])
    }
}

#[derive(Debug)]
struct CypherCollectAccumulator {
    values: Vec<Value>,
    distinct: bool,
    /// [`Self::distinct_key`] of every value kept, when `distinct`.
    seen: std::collections::HashSet<Vec<u8>>,
    /// Input column is a raw `DataType::Bytes` column (`uni_raw_bytes=true`); its
    /// `LargeBinary` elements are verbatim bytes, not tagged CypherValue payloads.
    raw_bytes: bool,
    /// Scope owning anything this accumulator interns; `None` disables it.
    scope: Option<Arc<HandleScope>>,
}

impl CypherCollectAccumulator {
    /// Pushes `val` into the accumulator, skipping duplicates when `distinct`.
    fn push_value(&mut self, val: Value) {
        if self.distinct && !self.seen.insert(Self::distinct_key(&val)) {
            return;
        }
        self.values.push(val);
    }

    /// Deduplication key for `collect(DISTINCT ...)`.
    ///
    /// Entities dedup by identity (`_vid` / `_eid`), so the two encodings of
    /// one node or edge — a `Value::Node` and an entity map — collapse to one
    /// regardless of property values (issue #134 family, #234). Every other
    /// value keys by its structure, with each scalar type-tagged by the codec,
    /// recursing into lists and maps (keys sorted) so an entity inside one is
    /// still keyed by identity.
    ///
    /// The key used to be the value's display string, which merged values
    /// that print alike — `1` and `'1'`, `[1]` and `['1']` — and split equal
    /// maps, whose display follows `HashMap` order.
    fn distinct_key(val: &Value) -> Vec<u8> {
        fn write(val: &Value, out: &mut Vec<u8>) {
            match val.entity_ref() {
                Some(EntityRef::Vertex(vid)) => {
                    out.push(b'n');
                    out.extend_from_slice(&vid.as_u64().to_le_bytes());
                }
                Some(EntityRef::Edge(eid)) => {
                    out.push(b'e');
                    out.extend_from_slice(&eid.as_u64().to_le_bytes());
                }
                None => match val {
                    Value::List(items) => {
                        out.push(b'l');
                        out.extend_from_slice(&(items.len() as u64).to_le_bytes());
                        for item in items {
                            write(item, out);
                        }
                    }
                    Value::Map(map) => {
                        let mut keys: Vec<&String> = map.keys().collect();
                        keys.sort();
                        out.push(b'm');
                        out.extend_from_slice(&(keys.len() as u64).to_le_bytes());
                        for key in keys {
                            out.extend_from_slice(&(key.len() as u64).to_le_bytes());
                            out.extend_from_slice(key.as_bytes());
                            write(&map[key], out);
                        }
                    }
                    // Equal numbers share a key: `1` and `1.0`, `0` and `-0.0`,
                    // every NaN.
                    Value::Float(f) => {
                        let bytes = uni_common::cypher_value_codec::encode(
                            &float_cmp::canonical_number(*f),
                        );
                        out.push(b's');
                        out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                        out.extend_from_slice(&bytes);
                    }
                    other => {
                        let bytes = uni_common::cypher_value_codec::encode(other);
                        out.push(b's');
                        out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                        out.extend_from_slice(&bytes);
                    }
                },
            }
        }
        let mut out = Vec::new();
        write(val, &mut out);
        out
    }
}

impl DfAccumulator for CypherCollectAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        let arr = &values[0];
        // Raw-`Bytes` columns must bypass the tagged CypherValue codec: read each
        // non-null `LargeBinary` element directly as `Value::Bytes` (#100).
        if self.raw_bytes
            && let Some(lb) = arr.as_any().downcast_ref::<LargeBinaryArray>()
        {
            for i in 0..lb.len() {
                if lb.is_null(i) {
                    continue;
                }
                self.push_value(Value::Bytes(lb.value(i).to_vec()));
            }
            return Ok(());
        }
        for i in 0..arr.len() {
            if arr.is_null(i) {
                continue;
            }
            // For struct columns (node/edge from OPTIONAL MATCH), the struct itself
            // may not be null, but the identity field (_vid/_eid) inside may be null.
            // Check the first child array of the struct to detect this case.
            if let Some(struct_arr) = arr.as_any().downcast_ref::<arrow::array::StructArray>()
                && struct_arr.num_columns() > 0
                && struct_arr.column(0).is_null(i)
            {
                continue;
            }
            let sv = ScalarValue::try_from_array(arr, i)
                .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
            let val = scalar_to_value(&sv)?;
            if val.is_null() {
                continue;
            }
            self.push_value(val);
        }
        Ok(())
    }
    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        // Always return a list (empty list, not null)
        let val = Value::List(self.values.clone());
        let bytes = uni_common::cypher_value_codec::encode(&val);
        // Past the threshold the list travels as a handle, so every operator
        // above copies 9 bytes per row rather than the whole encoding.
        // `decode` resolves it transparently, so consumers are unchanged.
        //
        // The encoding above is measured and then dropped on this path. That is
        // one wasted encode per group, against a saving on every row the group
        // fans out to — and the inline path below needs those bytes anyway, so
        // nothing is spent when interning does not fire.
        if bytes.len() >= COLLECT_INTERN_MIN_BYTES
            && let Some(scope) = &self.scope
        {
            let id = scope.register(Arc::new(val));
            return Ok(ScalarValue::LargeBinary(Some(
                uni_common::cypher_value_codec::encode_handle(id),
            )));
        }
        Ok(ScalarValue::LargeBinary(Some(bytes)))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.values.len() * 64
    }
    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        // States are LargeBinary containing encoded list values
        let arr = &states[0];
        if let Some(lb) = arr.as_any().downcast_ref::<LargeBinaryArray>() {
            for i in 0..lb.len() {
                if lb.is_null(i) {
                    continue;
                }
                let val = scalar_binary_to_value(lb.value(i))?;
                if let Value::List(items) = val {
                    for item in items {
                        if !item.is_null() {
                            self.push_value(item);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// The name-registered `_cypher_collect`, reachable when an expression names
/// the UDAF rather than being built by the planner. It has no scope, so it
/// never interns — correct, just without the saving.
pub fn create_cypher_collect_udaf() -> AggregateUDF {
    AggregateUDF::from(CypherCollectUdaf::new(None))
}

/// Create a Cypher collect() UDAF expression with optional distinct.
///
/// `scope` is the query's interning scope; pass `None` where no execution
/// context is available and the list will simply be carried inline.
pub fn create_cypher_collect_expr(
    arg: datafusion::logical_expr::Expr,
    distinct: bool,
    scope: Option<Arc<HandleScope>>,
) -> datafusion::logical_expr::Expr {
    // We use the UDAF's call() but need to set distinct separately.
    // For now, always include arg directly - distinct is handled in the accumulator.
    let udaf = Arc::new(AggregateUDF::from(CypherCollectUdaf::new(scope)));
    if distinct {
        // Create with distinct flag set
        datafusion::logical_expr::Expr::AggregateFunction(
            datafusion::logical_expr::expr::AggregateFunction::new_udf(
                udaf,
                vec![arg],
                true, // distinct
                None,
                vec![],
                None,
            ),
        )
    } else {
        udaf.call(vec![arg])
    }
}

// ============================================================================
// Cypher percentileDisc / percentileCont UDAFs
// ============================================================================

/// Custom UDAF for Cypher `percentileDisc()` and `percentileCont()`.
///
/// The input reaches it as it is, not cast to `Float64`: the values are
/// kept as exact numbers and folded by [`crate::percentile`], the definition
/// the fallback executor uses too. `percentileDisc` answers one of its
/// inputs, so over an integer column it answers an integer; read through
/// `f64` it answered `3.0` for `3` and `2^53` for `2^53 + 1`.
#[derive(Debug, Clone)]
struct CypherPercentileUdaf {
    signature: Signature,
    /// `percentileCont` when set, `percentileDisc` otherwise.
    cont: bool,
}

impl CypherPercentileUdaf {
    fn new(cont: bool) -> Self {
        Self {
            signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
            cont,
        }
    }

    fn function(&self) -> &'static str {
        if self.cont {
            "percentileCont"
        } else {
            "percentileDisc"
        }
    }
}

impl PartialEq for CypherPercentileUdaf {
    fn eq(&self, other: &Self) -> bool {
        self.cont == other.cont && self.signature == other.signature
    }
}

impl Eq for CypherPercentileUdaf {}

impl Hash for CypherPercentileUdaf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

impl AggregateUDFImpl for CypherPercentileUdaf {
    fn name(&self) -> &str {
        if self.cont {
            "percentilecont"
        } else {
            "percentiledisc"
        }
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, args: &[DataType]) -> DFResult<DataType> {
        if self.cont {
            return Ok(DataType::Float64);
        }
        // An input's own type where the column has one, a Cypher value for
        // a column of mixed (or unknown) type.
        Ok(match args.first() {
            Some(t) if t.is_integer() => DataType::Int64,
            Some(t) if t.is_floating() || matches!(t, DataType::Null) => DataType::Float64,
            _ => DataType::LargeBinary,
        })
    }
    fn accumulator(
        &self,
        acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> DFResult<Box<dyn DfAccumulator>> {
        // A raw `Bytes` column holds verbatim bytes, not Cypher values; it
        // is not a number, and must not be decoded as one (#93/#100).
        let raw_bytes = acc_args
            .expr_fields
            .first()
            .and_then(|field| field.metadata().get("uni_raw_bytes"))
            .is_some_and(|v| v == "true");
        Ok(Box::new(CypherPercentileAccumulator {
            values: Vec::new(),
            percentile: None,
            function: self.function(),
            cont: self.cont,
            return_type: acc_args.return_field.data_type().clone(),
            raw_bytes,
        }))
    }
    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> DFResult<Vec<Arc<arrow::datatypes::Field>>> {
        // The values travel as Cypher values, so an integer stays an integer
        // across a partial aggregate.
        Ok(vec![
            Arc::new(arrow::datatypes::Field::new(
                format!("{}_values", args.name),
                DataType::List(Arc::new(arrow::datatypes::Field::new(
                    "item",
                    DataType::LargeBinary,
                    true,
                ))),
                true,
            )),
            Arc::new(arrow::datatypes::Field::new(
                format!("{}_percentile", args.name),
                DataType::Float64,
                true,
            )),
        ])
    }
}

#[derive(Debug)]
struct CypherPercentileAccumulator {
    /// Every non-NULL input, an `Int` or a `Float`.
    values: Vec<Value>,
    /// The first non-NULL percentile argument.
    percentile: Option<f64>,
    function: &'static str,
    cont: bool,
    return_type: DataType,
    raw_bytes: bool,
}

/// One cell of an aggregate argument as a Cypher value.
fn percentile_cell(arr: &ArrayRef, i: usize, raw_bytes: bool) -> DFResult<Value> {
    if arr.is_null(i) {
        return Ok(Value::Null);
    }
    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        return Ok(Value::Int(a.value(i)));
    }
    if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        return Ok(Value::Float(a.value(i)));
    }
    if let Some(lb) = arr.as_any().downcast_ref::<LargeBinaryArray>() {
        return if raw_bytes {
            Ok(Value::Bytes(lb.value(i).to_vec()))
        } else {
            scalar_binary_to_value(lb.value(i))
        };
    }
    match ScalarValue::try_from_array(arr, i)? {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Ok(Value::String(s)),
        scalar => scalar_to_value(&scalar),
    }
}

impl CypherPercentileAccumulator {
    fn push(&mut self, v: &Value) -> DFResult<()> {
        let read = crate::percentile::read_input(v, self.function)
            .map_err(datafusion::error::DataFusionError::Execution)?;
        if let Some(n) = read {
            self.values.push(n);
        }
        Ok(())
    }

    fn set_percentile(&mut self, p: &Value) -> DFResult<()> {
        if self.percentile.is_none() {
            self.percentile = crate::percentile::read_percentile(p, self.function)
                .map_err(datafusion::error::DataFusionError::Execution)?;
        }
        Ok(())
    }
}

impl DfAccumulator for CypherPercentileAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        let expr_arr = &values[0];
        let pct_arr = &values[1];
        for i in 0..expr_arr.len() {
            // The percentile is read from the first row that has one.
            if self.percentile.is_none() {
                self.set_percentile(&percentile_cell(pct_arr, i, false)?)?;
            }
            self.push(&percentile_cell(expr_arr, i, self.raw_bytes)?)?;
        }
        Ok(())
    }
    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        let pct = self.percentile.unwrap_or(0.0);
        let result = if self.cont {
            crate::percentile::percentile_cont(&mut self.values, pct)
        } else {
            crate::percentile::percentile_disc(&mut self.values, pct)
        };
        Ok(match (&self.return_type, result) {
            (DataType::Int64, Value::Int(i)) => ScalarValue::Int64(Some(i)),
            (DataType::Int64, Value::Null) => ScalarValue::Int64(None),
            (DataType::Float64, Value::Float(f)) => ScalarValue::Float64(Some(f)),
            (DataType::Float64, Value::Null) => ScalarValue::Float64(None),
            (DataType::LargeBinary, Value::Null) => ScalarValue::LargeBinary(None),
            (DataType::LargeBinary, v) => {
                ScalarValue::LargeBinary(Some(uni_common::cypher_value_codec::encode(&v)))
            }
            (t, v) => {
                return Err(datafusion::error::DataFusionError::Internal(format!(
                    "{}() produced {v:?} for a {t} result",
                    self.function
                )));
            }
        })
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.values.capacity() * std::mem::size_of::<Value>()
    }
    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        let list_values: Vec<ScalarValue> = self
            .values
            .iter()
            .map(|v| ScalarValue::LargeBinary(Some(uni_common::cypher_value_codec::encode(v))))
            .collect();
        let list_scalar = ScalarValue::List(ScalarValue::new_list(
            &list_values,
            &DataType::LargeBinary,
            true,
        ));
        Ok(vec![list_scalar, ScalarValue::Float64(self.percentile)])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        let list_arr = &states[0];
        let pct_arr = &states[1];
        if self.percentile.is_none()
            && let Some(f64_arr) = pct_arr.as_any().downcast_ref::<Float64Array>()
        {
            self.percentile = (0..f64_arr.len())
                .find(|&i| !f64_arr.is_null(i))
                .map(|i| f64_arr.value(i));
        }
        let Some(list_array) = list_arr.as_any().downcast_ref::<arrow_array::ListArray>() else {
            return Err(datafusion::error::DataFusionError::Internal(format!(
                "{}() state is a {}, not a list",
                self.function,
                list_arr.data_type()
            )));
        };
        for i in 0..list_array.len() {
            if list_array.is_null(i) {
                continue;
            }
            let inner = list_array.value(i);
            for j in 0..inner.len() {
                // Partial states are Cypher values, whatever the input was.
                let v = percentile_cell(&inner, j, false)?;
                self.push(&v)?;
            }
        }
        Ok(())
    }
}

/// The Cypher `percentileDisc()` aggregate: an input value, exactly.
pub fn create_cypher_percentile_disc_udaf() -> AggregateUDF {
    AggregateUDF::from(CypherPercentileUdaf::new(false))
}

/// The Cypher `percentileCont()` aggregate: a float, interpolated between
/// exact inputs.
pub fn create_cypher_percentile_cont_udaf() -> AggregateUDF {
    AggregateUDF::from(CypherPercentileUdaf::new(true))
}

// ============================================================================
// similar_to / vector_similarity -> Float64
// ============================================================================

/// Shared invocation logic for similarity UDFs.
///
/// Both `similar_to` and `vector_similarity` compute pure vector-vector
/// cosine similarity in the DataFusion path. Storage-dependent cases
/// (auto-embed, FTS) are handled in the ReadQuery executor path.
/// `similar_to`'s optional third argument is parsed and checked as in every
/// other evaluator.
fn invoke_similarity_udf(func_name: &str, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
    if let Some(scores) = stored_vector_similarity(&args) {
        return scores;
    }
    let output_type = DataType::Float64;
    let is_similar_to = func_name == "similar_to";
    invoke_cypher_udf(args, &output_type, |val_args| {
        let scored = if is_similar_to {
            crate::similar_to::eval_similar_to_pure_args(val_args)
        } else if val_args.len() == 2 {
            crate::similar_to::eval_similar_to_pure(&val_args[0], &val_args[1])
        } else {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "{func_name} takes 2 arguments, got {}",
                val_args.len()
            )));
        };
        scored.map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
    })
}

/// The cosine of two stored vectors, read straight from their Arrow buffers.
///
/// `None` unless both arguments are `FixedSizeList<Float32>` of one width and
/// at least one is an array; every other call takes the `Value` path. The
/// arithmetic is the branch of `eval_similar_to_pure` that two `Value::Vector`
/// operands take, so the scores are the same: f64, never narrowed.
fn stored_vector_similarity(args: &ScalarFunctionArgs) -> Option<DFResult<ColumnarValue>> {
    use crate::similar_to::{F32Rows, cosine_similarity_inner};

    let [left, right] = args.args.as_slice() else {
        return None;
    };
    let (left, right) = (F32Rows::try_new(left)?, F32Rows::try_new(right)?);
    if left.width() != right.width() || !(left.is_array() || right.is_array()) {
        return None;
    }
    let mut scores = arrow_array::builder::Float64Builder::with_capacity(args.number_rows);
    for row in 0..args.number_rows {
        match (left.row(row), right.row(row)) {
            (Some(a), Some(b)) => match cosine_similarity_inner(a, b) {
                Ok(score) => scores.append_value(score),
                Err(e) => {
                    return Some(Err(datafusion::error::DataFusionError::Execution(
                        e.to_string(),
                    )));
                }
            },
            _ => scores.append_null(),
        }
    }
    Some(Ok(ColumnarValue::Array(Arc::new(scores.finish()))))
}

cypher_scalar_udf! {
    /// Create the `similar_to` UDF for unified similarity scoring.
    create_similar_to_udf => SimilarToUdf,
    name: "similar_to",
    signature: Signature::new(TypeSignature::VariadicAny, Volatility::Immutable),
    return_type: DataType::Float64,
    invoke(args) {
    invoke_similarity_udf("similar_to", args)
    }
}

cypher_scalar_udf! {
    /// Create the `vector_similarity` UDF (alias for similar_to with two vector args).
    create_vector_similarity_udf => VectorSimilarityUdf,
    name: "vector_similarity",
    signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
    return_type: DataType::Float64,
    invoke(args) {
    invoke_similarity_udf("vector_similarity", args)
    }
}

/// Shared invocation logic for the `sparse_similar_to` UDF.
///
/// Computes the pure sparse-vector dot product between two `Value::SparseVector`
/// operands. Storage-backed retrieval lives in the `uni.sparse.query` procedure.
fn invoke_sparse_similarity_udf(args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
    let output_type = DataType::Float64;
    invoke_cypher_udf(args, &output_type, |val_args| {
        if val_args.len() != 2 {
            return Err(datafusion::error::DataFusionError::Execution(
                "sparse_similar_to takes 2 arguments".to_string(),
            ));
        }
        crate::similar_to::eval_sparse_similar_to_pure(&val_args[0], &val_args[1])
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))
    })
}

cypher_scalar_udf! {
    /// Create the `sparse_similar_to` UDF for learned-sparse dot-product scoring.
    create_sparse_similar_to_udf => SparseSimilarToUdf,
    name: "sparse_similar_to",
    signature: Signature::new(TypeSignature::Any(2), Volatility::Immutable),
    return_type: DataType::Float64,
    invoke(args) {
    invoke_sparse_similarity_udf(args)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::FunctionRegistry;

    /// The grouped Cypher `sum` keeps each group exact, widens only the group
    /// that overflows, and merges partial states and emits groups in order as
    /// DataFusion's multi-phase aggregation drives it.
    #[test]
    fn grouped_cypher_sum_is_exact_per_group() {
        use datafusion::logical_expr::{EmitTo, GroupsAccumulator};
        let decode = |arr: &ArrayRef| -> Vec<Value> {
            let arr = arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
            (0..arr.len())
                .map(|i| {
                    if arr.is_null(i) {
                        Value::Null
                    } else {
                        uni_common::cypher_value_codec::decode(arr.value(i)).unwrap()
                    }
                })
                .collect()
        };
        let two_53 = 1_i64 << 53;
        // Groups: 0 exact above 2^53, 1 overflowing, 2 all NULL, 3 a float.
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(two_53),
            Some(i64::MAX),
            None,
            Some(1),
            Some(1),
        ]));
        let groups = [0, 1, 2, 0, 1];
        let mut partial = CypherSumGroupsAccumulator::new(false);
        partial.update_batch(&[ints], &groups, None, 3).unwrap();
        let floats: ArrayRef = Arc::new(Float64Array::from(vec![Some(0.5)]));
        partial.update_batch(&[floats], &[3], None, 4).unwrap();
        let state = partial.state(EmitTo::All).unwrap();

        let mut fin = CypherSumGroupsAccumulator::new(false);
        // Merged into reordered groups, twice: every total doubles.
        fin.merge_batch(&state, &[3, 2, 1, 0], None, 4).unwrap();
        fin.merge_batch(&state, &[3, 2, 1, 0], None, 4).unwrap();
        let first = fin.evaluate(EmitTo::First(1)).unwrap();
        assert_eq!(decode(&first), vec![Value::Float(1.0)]);
        let rest = fin.evaluate(EmitTo::All).unwrap();
        assert_eq!(
            decode(&rest),
            vec![
                Value::Int(0),
                // 2^63 from the overflow, twice.
                Value::Float(2f64.powi(64)),
                Value::Int(2 * (two_53 + 1)),
            ]
        );

        // `avg` over the same: NULL for the all-NULL group.
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), Some(2), None]));
        let mut avg = CypherSumGroupsAccumulator::new(true);
        avg.update_batch(&[ints], &[0, 0, 1], None, 2).unwrap();
        assert_eq!(
            decode(&avg.evaluate(EmitTo::All).unwrap()),
            vec![Value::Float(1.5), Value::Null]
        );
    }

    /// `large_binary_row` gates the run-length memo that decides whether a UDF
    /// argument is re-decoded for a row (#245). A wrong `Some` there makes the
    /// previous row's decoded value stand in for this one, silently.
    #[test]
    fn large_binary_row_reports_only_real_bytes() {
        use arrow::array::LargeBinaryArray;

        let arr: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
            Some(b"abc".as_ref()),
            None,
            Some(b"abd".as_ref()),
        ]));
        assert_eq!(large_binary_row(&arr, 0), Some(b"abc".as_ref()));
        // A null must not compare equal to the previous row's bytes, or the memo
        // would reuse a value where `Value::Null` is required.
        assert_eq!(large_binary_row(&arr, 1), None);
        // Equal length, different bytes: the memo compares bytes, not lengths.
        assert_eq!(large_binary_row(&arr, 2), Some(b"abd".as_ref()));
        assert_ne!(large_binary_row(&arr, 0), large_binary_row(&arr, 2));

        // A non-LargeBinary column is never memoised: its per-row read is cheap
        // and the comparison would not repay itself.
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![7i64, 7, 7]));
        assert_eq!(large_binary_row(&ints, 0), None);
    }

    /// `cypher_value_order` used `partial_cmp(..).unwrap_or(Ordering::Equal)`,
    /// which made NaN compare Equal to every number. `accumulate` then kept
    /// whichever value it happened to see first, so `min`/`max` over a column
    /// containing NaN returned an INPUT-ORDER-DEPENDENT element. `total_cmp`
    /// gives a deterministic total order instead.
    #[test]
    fn min_max_ordering_is_not_input_order_dependent_with_nan() {
        use std::cmp::Ordering;
        let nan = Value::Float(f64::NAN);
        let one = Value::Float(1.0);
        let ten = Value::Int(10);

        // NaN must not tie with an ordinary number in either direction, and the
        // two directions must disagree — that is what "ordered" means.
        for other in [&one, &ten] {
            let fwd = cypher_value_order(&nan, other);
            let rev = cypher_value_order(other, &nan);
            assert_ne!(
                fwd,
                Ordering::Equal,
                "NaN must not compare Equal to {other:?}"
            );
            assert_eq!(fwd.reverse(), rev, "the comparison must be antisymmetric");
        }

        // Control: ordinary values still order correctly, across Int/Float too.
        assert_eq!(cypher_value_order(&one, &ten), Ordering::Less);
        assert_eq!(cypher_value_order(&ten, &one), Ordering::Greater);
        assert_eq!(
            cypher_value_order(&Value::Int(3), &Value::Float(3.0)),
            Ordering::Equal
        );
    }

    /// `_cv_to_bool` did `decode_bool(bytes).unwrap_or(false)` AFTER the tag
    /// had already matched, so a truncated payload silently evaluated to
    /// `false` — failing the enclosing WHERE and making the row VANISH.
    /// A matched tag that does not decode is corruption and must be reported.
    #[test]
    fn cv_to_bool_reports_a_corrupt_payload_instead_of_answering_false() {
        use uni_common::cypher_value_codec::encode;
        let udf = CvToBoolUdf::new();

        let valid = encode(&Value::Bool(true));
        // Keep the TAG_BOOL byte, drop the payload.
        let truncated = valid[..1].to_vec();

        let call = |bytes: Vec<u8>| {
            udf.invoke_with_args(ScalarFunctionArgs {
                args: vec![ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(bytes)))],
                arg_fields: vec![Arc::new(arrow::datatypes::Field::new(
                    "v",
                    DataType::LargeBinary,
                    true,
                ))],
                number_rows: 1,
                return_field: Arc::new(arrow::datatypes::Field::new(
                    "out",
                    DataType::Boolean,
                    true,
                )),
                config_options: Arc::new(datafusion::config::ConfigOptions::default()),
            })
        };

        assert!(
            call(truncated.clone()).is_err(),
            "a truncated boolean payload must be an error, not `false` — \
             answering false silently drops the row from a WHERE"
        );

        // Control: a well-formed payload still answers true, so the assertion
        // above is not passing because everything errors.
        match call(valid).expect("a valid TAG_BOOL payload must still decode") {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(b))) => assert!(b),
            other => panic!("expected Boolean(Some(true)), got {other:?}"),
        }
    }

    /// An encoded NULL in a boolean context is NULL, and a non-boolean is a
    /// type error. Both read as `false`: under `NOT` a NULL row was kept, and a
    /// non-boolean silently failed its `WHERE`. Scalar and array inputs alike.
    #[test]
    fn cv_to_bool_is_three_valued_and_strict() {
        use uni_common::cypher_value_codec::encode;
        let udf = CvToBoolUdf::new();
        let field = |name: &str, t: DataType| Arc::new(arrow::datatypes::Field::new(name, t, true));
        let call = |arg: ColumnarValue, rows: usize| {
            udf.invoke_with_args(ScalarFunctionArgs {
                args: vec![arg],
                arg_fields: vec![field("v", DataType::LargeBinary)],
                number_rows: rows,
                return_field: field("out", DataType::Boolean),
                config_options: Arc::new(datafusion::config::ConfigOptions::default()),
            })
        };
        let scalar = |v: &Value| {
            call(
                ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(encode(v)))),
                1,
            )
        };

        match scalar(&Value::Null).expect("an encoded NULL decodes") {
            ColumnarValue::Scalar(ScalarValue::Boolean(None)) => {}
            other => panic!("expected Boolean(None), got {other:?}"),
        }
        for v in [Value::Int(1), Value::String("true".into())] {
            assert!(scalar(&v).is_err(), "{v:?} is not a boolean");
        }

        let array = |vs: &[Value]| {
            let bytes: Vec<Vec<u8>> = vs.iter().map(encode).collect();
            let arr = arrow_array::LargeBinaryArray::from_iter_values(bytes.iter());
            call(ColumnarValue::Array(Arc::new(arr)), vs.len())
        };
        let ColumnarValue::Array(out) =
            array(&[Value::Bool(true), Value::Null, Value::Bool(false)]).expect("booleans")
        else {
            panic!("expected an array");
        };
        let out = out
            .as_any()
            .downcast_ref::<arrow_array::BooleanArray>()
            .expect("Boolean array");
        assert_eq!(
            out.iter().collect::<Vec<_>>(),
            vec![Some(true), None, Some(false)]
        );
        assert!(array(&[Value::Bool(true), Value::Int(0)]).is_err());
    }

    /// `get_value_from_array`'s third decode fallback ended in
    /// `.unwrap_or(Value::Null)`, so a LargeBinary blob that is neither
    /// codec-tagged nor JSON became a NULL indistinguishable from a genuinely
    /// absent value. The enclosing fn returns `DFResult`.
    #[test]
    fn an_undecodable_blob_is_an_error_not_a_null() {
        // 0xFF is not a codec tag and not valid JSON.
        let bad: ArrayRef = Arc::new(LargeBinaryArray::from(vec![Some(
            [0xFFu8, 0xFE, 0xFD].as_ref(),
        )]));
        assert!(
            get_value_from_array(&bad, 0, None).is_err(),
            "an undecodable LargeBinary blob must error, not read as NULL"
        );

        // Controls: a codec-encoded value, a JSON blob, and a genuine SQL null
        // all still behave — so the assertion above is not passing because the
        // function now rejects everything.
        let good: ArrayRef = Arc::new(LargeBinaryArray::from(vec![Some(
            uni_common::cypher_value_codec::encode(&Value::Int(7)).as_slice(),
        )]));
        assert_eq!(get_value_from_array(&good, 0, None).unwrap(), Value::Int(7));

        let json: ArrayRef = Arc::new(LargeBinaryArray::from(vec![Some(b"[1,2]".as_ref())]));
        assert!(
            get_value_from_array(&json, 0, None).is_ok(),
            "a JSON-encoded blob must still decode"
        );

        let null: ArrayRef = Arc::new(LargeBinaryArray::from(vec![None::<&[u8]>]));
        assert_eq!(get_value_from_array(&null, 0, None).unwrap(), Value::Null);
    }

    /// `scalar_binary_to_value` did `decode(bytes).unwrap_or(Value::Null)`, and
    /// `CypherMinMaxAccumulator::accumulate` opens with
    /// `if val.is_null() { return; }` — so a corrupt row was SILENTLY DROPPED
    /// from the aggregate, and if every row failed the group answered NULL over
    /// a column that had values.
    #[test]
    fn min_max_reports_a_corrupt_row_instead_of_dropping_it() {
        use datafusion::logical_expr::Accumulator as _;
        use uni_common::cypher_value_codec::encode;

        let mut acc = CypherMinMaxAccumulator {
            current: None,
            is_max: false,
            return_type: DataType::LargeBinary,
            raw_bytes: false,
        };
        let corrupt: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
            Some(encode(&Value::Int(5)).as_slice()),
            Some([0xFFu8, 0xFE].as_ref()),
        ]));
        assert!(
            acc.update_batch(&[corrupt]).is_err(),
            "a corrupt row must surface as an error, not be quietly skipped"
        );

        // Control: a clean batch still aggregates.
        let mut acc = CypherMinMaxAccumulator {
            current: None,
            is_max: false,
            return_type: DataType::LargeBinary,
            raw_bytes: false,
        };
        let clean: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
            Some(encode(&Value::Int(5)).as_slice()),
            Some(encode(&Value::Int(2)).as_slice()),
        ]));
        acc.update_batch(&[clean]).expect("a clean batch must work");
        assert_eq!(acc.current, Some(Value::Int(2)), "min of 5 and 2 is 2");
    }

    #[test]
    fn test_register_udfs() {
        let ctx = SessionContext::new();
        register_cypher_udfs(&ctx).unwrap();

        // Verify only graph-specific and necessary UDFs are registered
        // Type conversions use CAST, string functions use DataFusion built-ins
        assert!(ctx.udf("id").is_ok());
        assert!(ctx.udf("type").is_ok());
        assert!(ctx.udf("keys").is_ok());
        assert!(ctx.udf("range").is_ok());
        assert!(
            ctx.udf("_make_cypher_list").is_ok(),
            "_make_cypher_list UDF should be registered"
        );
        assert!(
            ctx.udf("_cv_to_bool").is_ok(),
            "_cv_to_bool UDF should be registered"
        );
    }

    #[test]
    fn test_id_udf_signature() {
        let udf = create_id_udf();
        assert_eq!(udf.name(), "id");
    }

    #[test]
    fn id_udf_preserves_ephemeral_bits_and_nulls() {
        use datafusion::config::ConfigOptions;
        let udf = create_id_udf();
        for input in [
            ColumnarValue::Array(Arc::new(UInt64Array::from(vec![
                Some(1 << 63),
                None,
                Some(7),
            ]))),
            ColumnarValue::Array(Arc::new(Int64Array::from(vec![
                Some(i64::MIN),
                None,
                Some(7),
            ]))),
            ColumnarValue::Array(Arc::new(arrow_array::StructArray::new(
                vec![Arc::new(arrow_schema::Field::new(
                    "_vid",
                    DataType::UInt64,
                    true,
                ))]
                .into(),
                vec![Arc::new(UInt64Array::from(vec![1 << 63, 111, 7]))],
                Some(arrow::buffer::NullBuffer::from(vec![true, false, true])),
            ))),
        ] {
            let ty = input.data_type();
            assert_eq!(
                udf.return_type(std::slice::from_ref(&ty)).unwrap(),
                DataType::Int64
            );
            let result = udf
                .invoke_with_args(ScalarFunctionArgs {
                    args: vec![input],
                    arg_fields: vec![Arc::new(arrow_schema::Field::new("id", ty, true))],
                    number_rows: 3,
                    return_field: Arc::new(arrow_schema::Field::new("id", DataType::Int64, true)),
                    config_options: Arc::new(ConfigOptions::default()),
                })
                .unwrap()
                .to_array(3)
                .unwrap();
            let ids = result.as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(
                ids.iter().collect::<Vec<_>>(),
                vec![Some(i64::MIN), None, Some(7)]
            );
        }
    }

    #[test]
    fn test_has_null_udf() {
        use datafusion::arrow::datatypes::{DataType, Field};
        use datafusion::config::ConfigOptions;
        use datafusion::scalar::ScalarValue;
        use std::sync::Arc;

        let udf = create_has_null_udf();

        // Test [1, 2, null] (Int64)
        let values = vec![
            ScalarValue::Int64(Some(1)),
            ScalarValue::Int64(Some(2)),
            ScalarValue::Int64(None),
        ];

        // Construct list manually
        let list_scalar = ScalarValue::List(ScalarValue::new_list(&values, &DataType::Int64, true));

        let list_field = Arc::new(Field::new(
            "item",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            true,
        ));

        let args = ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(list_scalar)],
            arg_fields: vec![list_field],
            number_rows: 1,
            return_field: Arc::new(Field::new("result", DataType::Boolean, true)),
            config_options: Arc::new(ConfigOptions::default()),
        };

        let result = udf.invoke_with_args(args).unwrap();

        if let ColumnarValue::Scalar(ScalarValue::Boolean(Some(b))) = result {
            assert!(b, "has_null should return true for list with null");
        } else {
            panic!("Unexpected result: {:?}", result);
        }
    }

    // ====================================================================
    // range() null handling
    // ====================================================================

    fn range_lists(cv: &ColumnarValue) -> Vec<Option<Vec<i64>>> {
        let arr = cv.clone().into_array(1).unwrap();
        let list = arr
            .as_any()
            .downcast_ref::<arrow_array::ListArray>()
            .expect("range returns a List<Int64>");
        (0..list.len())
            .map(|r| {
                (!list.is_null(r)).then(|| {
                    let v = list.value(r);
                    let ints = v.as_any().downcast_ref::<Int64Array>().unwrap();
                    ints.values().to_vec()
                })
            })
            .collect()
    }

    /// Null scalars (untyped, typed, and an encoded Cypher null) make `range`
    /// null, ahead of a zero step or a non-integer elsewhere.
    #[test]
    fn test_range_udf_null_scalar_returns_null() {
        let udf = create_range_udf();
        let cv_null =
            ScalarValue::LargeBinary(Some(uni_common::cypher_value_codec::encode(&Value::Null)));
        for args in [
            vec![ScalarValue::Int64(Some(0)), ScalarValue::Null],
            vec![ScalarValue::Int64(None), ScalarValue::Int64(Some(3))],
            vec![
                ScalarValue::Int64(Some(0)),
                ScalarValue::Int64(Some(3)),
                cv_null.clone(),
            ],
            vec![
                ScalarValue::Null,
                ScalarValue::Int64(Some(3)),
                ScalarValue::Int64(Some(0)),
            ],
            vec![ScalarValue::Float64(Some(0.5)), ScalarValue::Null],
        ] {
            let out = udf
                .invoke_with_args(make_multi_scalar_args_with_return(
                    args.clone(),
                    udf.return_type(&[]).unwrap(),
                ))
                .unwrap();
            assert!(matches!(out, ColumnarValue::Scalar(_)), "{args:?}");
            assert_eq!(range_lists(&out), vec![None], "range({args:?})");
        }
    }

    /// A null slot in an argument column nulls that row only.
    #[test]
    fn test_range_udf_null_array_slot_nulls_that_row() {
        use datafusion::arrow::datatypes::Field;
        use datafusion::config::ConfigOptions;

        let udf = create_range_udf();
        let ends: ArrayRef = Arc::new(Int64Array::from(vec![Some(2), None, Some(0)]));
        let args = ScalarFunctionArgs {
            args: vec![
                ColumnarValue::Scalar(ScalarValue::Int64(Some(0))),
                ColumnarValue::Array(ends),
            ],
            arg_fields: vec![
                Arc::new(Field::new("s", DataType::Int64, true)),
                Arc::new(Field::new("e", DataType::Int64, true)),
            ],
            number_rows: 3,
            return_field: Arc::new(Field::new("r", udf.return_type(&[]).unwrap(), true)),
            config_options: Arc::new(ConfigOptions::default()),
        };
        let out = udf.invoke_with_args(args).unwrap();
        assert_eq!(
            range_lists(&out),
            vec![Some(vec![0, 1, 2]), None, Some(vec![0])]
        );
    }

    /// A non-null, non-integer argument and a zero step keep their errors.
    #[test]
    fn test_range_udf_type_and_step_errors() {
        let udf = create_range_udf();
        let err = udf
            .invoke_with_args(make_multi_scalar_args_with_return(
                vec![
                    ScalarValue::Int64(Some(0)),
                    ScalarValue::Utf8(Some("a".into())),
                ],
                udf.return_type(&[]).unwrap(),
            ))
            .unwrap_err()
            .to_string();
        assert!(err.contains("InvalidArgumentType"), "{err}");
        let err = udf
            .invoke_with_args(make_multi_scalar_args_with_return(
                vec![
                    ScalarValue::Int64(Some(0)),
                    ScalarValue::Int64(Some(3)),
                    ScalarValue::Int64(Some(0)),
                ],
                udf.return_type(&[]).unwrap(),
            ))
            .unwrap_err()
            .to_string();
        assert!(err.contains("NumberOutOfRange"), "{err}");
    }

    // ====================================================================
    // CypherValue Decode UDF Tests
    // ====================================================================

    /// Encode a JSON value to CypherValue binary bytes.
    fn json_to_cv_bytes(val: &serde_json::Value) -> Vec<u8> {
        let uni_val: uni_common::Value = val.clone().into();
        uni_common::cypher_value_codec::encode(&uni_val)
    }

    // Note: Old CypherValue decode UDF tests removed - those UDFs no longer exist.
    // CypherValue operations now route through Cypher-semantic UDFs instead.

    // ====================================================================
    // _make_cypher_list UDF Tests
    // ====================================================================

    /// Helper to create ScalarFunctionArgs from multiple scalar values.
    fn make_multi_scalar_args(scalars: Vec<ScalarValue>) -> ScalarFunctionArgs {
        make_multi_scalar_args_with_return(scalars, DataType::LargeBinary)
    }

    fn make_multi_scalar_args_with_return(
        scalars: Vec<ScalarValue>,
        return_type: DataType,
    ) -> ScalarFunctionArgs {
        use datafusion::arrow::datatypes::Field;
        use datafusion::config::ConfigOptions;

        let arg_fields: Vec<_> = scalars
            .iter()
            .enumerate()
            .map(|(i, s)| Arc::new(Field::new(format!("arg{i}"), s.data_type(), true)))
            .collect();
        let args: Vec<_> = scalars.into_iter().map(ColumnarValue::Scalar).collect();
        ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows: 1,
            return_field: Arc::new(Field::new("result", return_type, true)),
            config_options: Arc::new(ConfigOptions::default()),
        }
    }

    /// Decode a CypherValue LargeBinary scalar to a serde_json::Value.
    fn decode_cv_scalar(cv: &ColumnarValue) -> serde_json::Value {
        match cv {
            ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(bytes))) => {
                let val = uni_common::cypher_value_codec::decode(bytes)
                    .expect("failed to decode CypherValue output");
                val.into()
            }
            other => panic!("expected LargeBinary scalar, got {other:?}"),
        }
    }

    #[test]
    fn test_make_cypher_list_scalars() {
        let udf = create_make_cypher_list_udf();
        let args = make_multi_scalar_args(vec![
            ScalarValue::Int64(Some(1)),
            ScalarValue::Float64(Some(3.21)),
            ScalarValue::Utf8(Some("hello".to_string())),
            ScalarValue::Boolean(Some(true)),
            ScalarValue::Null,
        ]);
        let result = udf.invoke_with_args(args).unwrap();
        let json = decode_cv_scalar(&result);
        let arr = json.as_array().expect("should be array");
        assert_eq!(arr.len(), 5);
        assert_eq!(arr[0], serde_json::json!(1));
        assert_eq!(arr[1], serde_json::json!(3.21));
        assert_eq!(arr[2], serde_json::json!("hello"));
        assert_eq!(arr[3], serde_json::json!(true));
        assert!(arr[4].is_null());
    }

    #[test]
    fn test_make_cypher_list_empty() {
        let udf = create_make_cypher_list_udf();
        let args = make_multi_scalar_args(vec![]);
        let result = udf.invoke_with_args(args).unwrap();
        let json = decode_cv_scalar(&result);
        let arr = json.as_array().expect("should be array");
        assert!(arr.is_empty());
    }

    #[test]
    fn test_make_cypher_list_single() {
        let udf = create_make_cypher_list_udf();
        let args = make_multi_scalar_args(vec![ScalarValue::Int64(Some(42))]);
        let result = udf.invoke_with_args(args).unwrap();
        let json = decode_cv_scalar(&result);
        let arr = json.as_array().expect("should be array");
        assert_eq!(arr.len(), 1);
        assert_eq!(arr[0], serde_json::json!(42));
    }

    #[test]
    fn test_make_cypher_list_nested_cypher_value() {
        let udf = create_make_cypher_list_udf();
        // Create a CypherValue-encoded nested list [1, 2]
        let nested_bytes = json_to_cv_bytes(&serde_json::json!([1, 2]));
        let args = make_multi_scalar_args(vec![
            ScalarValue::LargeBinary(Some(nested_bytes)),
            ScalarValue::Int64(Some(3)),
        ]);
        let result = udf.invoke_with_args(args).unwrap();
        let json = decode_cv_scalar(&result);
        let arr = json.as_array().expect("should be array");
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0], serde_json::json!([1, 2]));
        assert_eq!(arr[1], serde_json::json!(3));
    }

    // ====================================================================
    // _cypher_in UDF Tests
    // ====================================================================

    /// Helper: make a 2-arg ScalarFunctionArgs with CypherValue scalars for _cypher_in.
    fn make_cypher_in_args(
        element: &serde_json::Value,
        list: &serde_json::Value,
    ) -> ScalarFunctionArgs {
        make_multi_scalar_args_with_return(
            vec![
                ScalarValue::LargeBinary(Some(json_to_cv_bytes(element))),
                ScalarValue::LargeBinary(Some(json_to_cv_bytes(list))),
            ],
            DataType::Boolean,
        )
    }

    #[test]
    fn test_cypher_in_found() {
        let udf = create_cypher_in_udf();
        let args = make_cypher_in_args(&serde_json::json!(3), &serde_json::json!([1, 2, 3]));
        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(b))) => assert!(b),
            other => panic!("expected Boolean(true), got {other:?}"),
        }
    }

    #[test]
    fn test_cypher_in_not_found() {
        let udf = create_cypher_in_udf();
        let args = make_cypher_in_args(&serde_json::json!(4), &serde_json::json!([1, 2, 3]));
        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(b))) => assert!(!b),
            other => panic!("expected Boolean(false), got {other:?}"),
        }
    }

    #[test]
    fn test_cypher_in_null_list() {
        let udf = create_cypher_in_udf();
        let args = make_multi_scalar_args_with_return(
            vec![
                ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!(1)))),
                ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!(null)))),
            ],
            DataType::Boolean,
        );
        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Scalar(ScalarValue::Boolean(None)) => {} // null
            other => panic!("expected Boolean(None) for null list, got {other:?}"),
        }
    }

    #[test]
    fn test_cypher_in_null_element_nonempty() {
        let udf = create_cypher_in_udf();
        let args = make_multi_scalar_args_with_return(
            vec![
                ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!(null)))),
                ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!([1, 2])))),
            ],
            DataType::Boolean,
        );
        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Scalar(ScalarValue::Boolean(None)) => {} // null
            other => panic!("expected Boolean(None) for null IN non-empty list, got {other:?}"),
        }
    }

    #[test]
    fn test_cypher_in_null_element_empty() {
        let udf = create_cypher_in_udf();
        let args = make_multi_scalar_args_with_return(
            vec![
                ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!(null)))),
                ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!([])))),
            ],
            DataType::Boolean,
        );
        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(b))) => assert!(!b),
            other => panic!("expected Boolean(false) for null IN [], got {other:?}"),
        }
    }

    #[test]
    fn test_cypher_in_not_found_with_null() {
        let udf = create_cypher_in_udf();
        let args = make_cypher_in_args(&serde_json::json!(4), &serde_json::json!([1, null, 3]));
        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Scalar(ScalarValue::Boolean(None)) => {} // null
            other => panic!("expected Boolean(None) for 4 IN [1,null,3], got {other:?}"),
        }
    }

    #[test]
    fn test_cypher_in_cross_type_int_float() {
        let udf = create_cypher_in_udf();
        let args = make_cypher_in_args(&serde_json::json!(1), &serde_json::json!([1.0, 2.0]));
        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(b))) => assert!(b),
            other => panic!("expected Boolean(true) for 1 IN [1.0, 2.0], got {other:?}"),
        }
    }

    // ====================================================================
    // _cypher_list_concat UDF Tests
    // ====================================================================

    #[test]
    fn test_list_concat_basic() {
        let udf = create_cypher_list_concat_udf();
        let args = make_multi_scalar_args(vec![
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!([1, 2])))),
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!([3, 4])))),
        ]);
        let result = udf.invoke_with_args(args).unwrap();
        let json = decode_cv_scalar(&result);
        assert_eq!(json, serde_json::json!([1, 2, 3, 4]));
    }

    #[test]
    fn test_list_concat_empty() {
        let udf = create_cypher_list_concat_udf();
        let args = make_multi_scalar_args(vec![
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!([])))),
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!([1])))),
        ]);
        let result = udf.invoke_with_args(args).unwrap();
        let json = decode_cv_scalar(&result);
        assert_eq!(json, serde_json::json!([1]));
    }

    #[test]
    fn test_list_concat_null_left() {
        let udf = create_cypher_list_concat_udf();
        let args = make_multi_scalar_args(vec![
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!(null)))),
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!([1])))),
        ]);
        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(bytes))) => {
                let uni_val = uni_common::cypher_value_codec::decode(&bytes).expect("decode");
                let json: serde_json::Value = uni_val.into();
                assert!(json.is_null(), "expected null, got {json}");
            }
            ColumnarValue::Scalar(ScalarValue::LargeBinary(None)) => {} // Arrow null is also acceptable
            other => panic!("expected null result, got {other:?}"),
        }
    }

    #[test]
    fn test_list_concat_null_right() {
        let udf = create_cypher_list_concat_udf();
        let args = make_multi_scalar_args(vec![
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!([1])))),
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!(null)))),
        ]);
        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(bytes))) => {
                let uni_val = uni_common::cypher_value_codec::decode(&bytes).expect("decode");
                let json: serde_json::Value = uni_val.into();
                assert!(json.is_null(), "expected null, got {json}");
            }
            ColumnarValue::Scalar(ScalarValue::LargeBinary(None)) => {}
            other => panic!("expected null result, got {other:?}"),
        }
    }

    // ====================================================================
    // _cypher_list_append UDF Tests
    // ====================================================================

    #[test]
    fn test_list_append_scalar() {
        let udf = create_cypher_list_append_udf();
        let args = make_multi_scalar_args(vec![
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!([1, 2])))),
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!(3)))),
        ]);
        let result = udf.invoke_with_args(args).unwrap();
        let json = decode_cv_scalar(&result);
        assert_eq!(json, serde_json::json!([1, 2, 3]));
    }

    #[test]
    fn test_list_prepend_scalar() {
        let udf = create_cypher_list_append_udf();
        let args = make_multi_scalar_args(vec![
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!(3)))),
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!([1, 2])))),
        ]);
        let result = udf.invoke_with_args(args).unwrap();
        let json = decode_cv_scalar(&result);
        assert_eq!(json, serde_json::json!([3, 1, 2]));
    }

    #[test]
    fn test_list_append_null_list() {
        let udf = create_cypher_list_append_udf();
        let args = make_multi_scalar_args(vec![
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!(null)))),
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!(3)))),
        ]);
        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(bytes))) => {
                let uni_val = uni_common::cypher_value_codec::decode(&bytes).expect("decode");
                let json: serde_json::Value = uni_val.into();
                assert!(json.is_null(), "expected null, got {json}");
            }
            ColumnarValue::Scalar(ScalarValue::LargeBinary(None)) => {}
            other => panic!("expected null result, got {other:?}"),
        }
    }

    #[test]
    fn test_list_append_null_scalar() {
        let udf = create_cypher_list_append_udf();
        let args = make_multi_scalar_args(vec![
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!([1, 2])))),
            ScalarValue::LargeBinary(Some(json_to_cv_bytes(&serde_json::json!(null)))),
        ]);
        let result = udf.invoke_with_args(args).unwrap();
        match result {
            ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(bytes))) => {
                let uni_val = uni_common::cypher_value_codec::decode(&bytes).expect("decode");
                let json: serde_json::Value = uni_val.into();
                assert!(json.is_null(), "expected null, got {json}");
            }
            ColumnarValue::Scalar(ScalarValue::LargeBinary(None)) => {}
            other => panic!("expected null result, got {other:?}"),
        }
    }

    // ====================================================================
    // _cypher_sort_key UDF Tests
    // ====================================================================

    #[test]
    fn test_sort_key_cross_type_ordering() {
        // Cypher ORDER BY type precedence (ascending):
        // Map < Node < Edge < List < Path < String < Bool < Temporal < Number < NaN < Null
        use uni_common::core::id::{Eid, Vid};
        use uni_common::{Edge, Node, Path, TemporalValue, Value};

        let map_val = Value::Map([("a".to_string(), Value::String("map".to_string()))].into());
        let node_val = Value::Node(Node {
            vid: Vid::new(1),
            labels: vec!["L".to_string()],
            properties: Default::default(),
        });
        let edge_val = Value::Edge(Edge {
            eid: Eid::new(1),
            edge_type: "T".to_string(),
            src: Vid::new(1),
            dst: Vid::new(2),
            properties: Default::default(),
        });
        let list_val = Value::List(vec![Value::Int(1)]);
        let path_val = Value::Path(Path {
            nodes: vec![Node {
                vid: Vid::new(1),
                labels: vec!["L".to_string()],
                properties: Default::default(),
            }],
            edges: vec![],
        });
        let string_val = Value::String("hello".to_string());
        let bool_val = Value::Bool(false);
        let temporal_val = Value::Temporal(TemporalValue::Date {
            days_since_epoch: 1000,
        });
        let number_val = Value::Int(42);
        let nan_val = Value::Float(f64::NAN);
        let null_val = Value::Null;

        let values = vec![
            &map_val,
            &node_val,
            &edge_val,
            &list_val,
            &path_val,
            &string_val,
            &bool_val,
            &temporal_val,
            &number_val,
            &nan_val,
            &null_val,
        ];

        let keys: Vec<Vec<u8>> = values.iter().map(|v| encode_cypher_sort_key(v)).collect();

        // Each key must be strictly less than the next
        for i in 0..keys.len() - 1 {
            assert!(
                keys[i] < keys[i + 1],
                "Expected sort_key({:?}) < sort_key({:?}), but {:?} >= {:?}",
                values[i],
                values[i + 1],
                keys[i],
                keys[i + 1]
            );
        }
    }

    #[test]
    fn test_sort_key_numbers() {
        let neg_inf = encode_cypher_sort_key(&Value::Float(f64::NEG_INFINITY));
        let neg_100 = encode_cypher_sort_key(&Value::Float(-100.0));
        let neg_1 = encode_cypher_sort_key(&Value::Int(-1));
        let zero_int = encode_cypher_sort_key(&Value::Int(0));
        let zero_float = encode_cypher_sort_key(&Value::Float(0.0));
        let one_int = encode_cypher_sort_key(&Value::Int(1));
        let one_float = encode_cypher_sort_key(&Value::Float(1.0));
        let hundred = encode_cypher_sort_key(&Value::Int(100));
        let pos_inf = encode_cypher_sort_key(&Value::Float(f64::INFINITY));
        let nan = encode_cypher_sort_key(&Value::Float(f64::NAN));

        assert!(neg_inf < neg_100, "-inf < -100");
        assert!(neg_100 < neg_1, "-100 < -1");
        assert!(neg_1 < zero_int, "-1 < 0");
        assert_eq!(zero_int, zero_float, "0 int == 0.0 float");
        assert!(zero_int < one_int, "0 < 1");
        assert_eq!(one_int, one_float, "1 int == 1.0 float");
        assert!(one_int < hundred, "1 < 100");
        assert!(hundred < pos_inf, "100 < +inf");
        // NaN gets rank 0x09, numbers get rank 0x08, so NaN > any number
        assert!(pos_inf < nan, "+inf < NaN");
    }

    #[test]
    fn test_sort_key_booleans() {
        let f = encode_cypher_sort_key(&Value::Bool(false));
        let t = encode_cypher_sort_key(&Value::Bool(true));
        assert!(f < t, "false < true");
    }

    #[test]
    fn test_sort_key_strings() {
        let empty = encode_cypher_sort_key(&Value::String(String::new()));
        let a = encode_cypher_sort_key(&Value::String("a".to_string()));
        let ab = encode_cypher_sort_key(&Value::String("ab".to_string()));
        let b = encode_cypher_sort_key(&Value::String("b".to_string()));

        assert!(empty < a, "'' < 'a'");
        assert!(a < ab, "'a' < 'ab'");
        assert!(ab < b, "'ab' < 'b'");
    }

    #[test]
    fn test_sort_key_lists() {
        let empty = encode_cypher_sort_key(&Value::List(vec![]));
        let one = encode_cypher_sort_key(&Value::List(vec![Value::Int(1)]));
        let one_two = encode_cypher_sort_key(&Value::List(vec![Value::Int(1), Value::Int(2)]));
        let two = encode_cypher_sort_key(&Value::List(vec![Value::Int(2)]));

        assert!(empty < one, "[] < [1]");
        assert!(one < one_two, "[1] < [1,2]");
        assert!(one_two < two, "[1,2] < [2]");
    }

    #[test]
    fn test_sort_key_temporal() {
        use uni_common::TemporalValue;

        let date1 = encode_cypher_sort_key(&Value::Temporal(TemporalValue::Date {
            days_since_epoch: 100,
        }));
        let date2 = encode_cypher_sort_key(&Value::Temporal(TemporalValue::Date {
            days_since_epoch: 200,
        }));
        assert!(date1 < date2, "earlier date < later date");

        // Different temporal variants should sort by variant rank
        let date = encode_cypher_sort_key(&Value::Temporal(TemporalValue::Date {
            days_since_epoch: i32::MAX,
        }));
        let local_time = encode_cypher_sort_key(&Value::Temporal(TemporalValue::LocalTime {
            nanos_since_midnight: 0,
        }));
        assert!(date < local_time, "Date < LocalTime (by variant rank)");
    }

    #[test]
    fn test_sort_key_nested_lists() {
        let inner_a = Value::List(vec![Value::Int(1)]);
        let inner_b = Value::List(vec![Value::Int(2)]);

        let list_a = encode_cypher_sort_key(&Value::List(vec![inner_a.clone()]));
        let list_b = encode_cypher_sort_key(&Value::List(vec![inner_b.clone()]));

        assert!(list_a < list_b, "[[1]] < [[2]]");
    }

    #[test]
    fn test_sort_key_null_handling() {
        let null_key = encode_cypher_sort_key(&Value::Null);
        assert_eq!(null_key, vec![0x0A], "Null produces [0x0A]");

        // Null should sort after everything else
        let number_key = encode_cypher_sort_key(&Value::Int(42));
        assert!(number_key < null_key, "number < null");
    }

    #[test]
    fn test_byte_stuff_roundtrip() {
        // Verify byte-stuffing preserves ordering with 0x00 bytes in data
        let s1 = Value::String("a\x00b".to_string());
        let s2 = Value::String("a\x00c".to_string());
        let s3 = Value::String("a\x01".to_string());

        let k1 = encode_cypher_sort_key(&s1);
        let k2 = encode_cypher_sort_key(&s2);
        let k3 = encode_cypher_sort_key(&s3);

        assert!(k1 < k2, "a\\x00b < a\\x00c");
        // After stuffing: "a\x00\xFFb" vs "a\x01"
        // 0x00 0xFF < 0x01 => "a\x00b" < "a\x01"
        assert!(k1 < k3, "a\\x00b < a\\x01");
    }

    #[test]
    fn test_sort_key_order_preserving_f64() {
        // Verify the f64 encoding preserves order
        let vals = [f64::NEG_INFINITY, -1.0, -0.0, 0.0, 1.0, f64::INFINITY];
        let encoded: Vec<[u8; 8]> = vals
            .iter()
            .map(|f| sort_key::encode_order_preserving_f64(*f))
            .collect();

        for i in 0..encoded.len() - 1 {
            assert!(
                encoded[i] <= encoded[i + 1],
                "encode({}) should <= encode({}), got {:?} vs {:?}",
                vals[i],
                vals[i + 1],
                encoded[i],
                encoded[i + 1]
            );
        }
    }

    // Regression tests: human-readable temporal strings must parse via sort_key_string_as_temporal.
    // These broke when the simplification commit removed the classify_temporal fallback.

    #[test]
    fn test_sort_key_string_as_temporal_time_with_offset() {
        let tv = sort_key::sort_key_string_as_temporal("12:35:15+05:00")
            .expect("should parse Time with positive offset");
        match tv {
            uni_common::TemporalValue::Time {
                nanos_since_midnight,
                offset_seconds,
            } => {
                assert_eq!(offset_seconds, 5 * 3600, "offset should be +05:00 = 18000s");
                // 12h 35m 15s in nanos
                let expected_nanos = (12 * 3600 + 35 * 60 + 15) * 1_000_000_000i64;
                assert_eq!(nanos_since_midnight, expected_nanos);
            }
            other => panic!("expected TemporalValue::Time, got {other:?}"),
        }
    }

    #[test]
    fn test_sort_key_string_as_temporal_time_negative_offset() {
        let tv = sort_key::sort_key_string_as_temporal("10:35:00-08:00")
            .expect("should parse Time with negative offset");
        match tv {
            uni_common::TemporalValue::Time {
                nanos_since_midnight,
                offset_seconds,
            } => {
                assert_eq!(
                    offset_seconds,
                    -8 * 3600,
                    "offset should be -08:00 = -28800s"
                );
                let expected_nanos = (10 * 3600 + 35 * 60) * 1_000_000_000i64;
                assert_eq!(nanos_since_midnight, expected_nanos);
            }
            other => panic!("expected TemporalValue::Time, got {other:?}"),
        }
    }

    #[test]
    fn test_sort_key_string_as_temporal_date() {
        use super::super::expr_eval::temporal_from_value;
        let tv = temporal_from_value(&Value::String("2024-01-15".into()))
            .expect("should parse Date string");
        match tv {
            uni_common::TemporalValue::Date { days_since_epoch } => {
                // 2024-01-15: verify it is a positive epoch offset (post-1970)
                assert!(days_since_epoch > 0, "2024-01-15 should be after epoch");
            }
            other => panic!("expected TemporalValue::Date, got {other:?}"),
        }
    }

    /// `[[0.5, -1.0, 2.0], NULL, [0.0, 0.0, 0.0]]`, the Arrow shape of a
    /// `VECTOR(3)` column.
    fn vector_column() -> ArrayRef {
        use arrow::datatypes::Float32Type;
        Arc::new(arrow_array::FixedSizeListArray::from_iter_primitive::<
            Float32Type,
            _,
            _,
        >(
            vec![
                Some(vec![Some(0.5), Some(-1.0), Some(2.0)]),
                None,
                Some(vec![Some(0.0), Some(0.0), Some(0.0)]),
            ],
            3,
        ))
    }

    fn invoke_size(arg: ColumnarValue, field_type: DataType) -> DFResult<ColumnarValue> {
        use arrow::datatypes::Field;
        use datafusion::config::ConfigOptions;
        let number_rows = match &arg {
            ColumnarValue::Array(a) => a.len(),
            ColumnarValue::Scalar(_) => 1,
        };
        create_cypher_size_udf().invoke_with_args(ScalarFunctionArgs {
            args: vec![arg],
            arg_fields: vec![Arc::new(Field::new("v", field_type, true))],
            number_rows,
            return_field: Arc::new(Field::new("size", DataType::Int64, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })
    }

    /// `size()` of a VECTOR column is its dimension count, null for a null
    /// row. It used to fall to the catch-all and error.
    #[test]
    fn size_of_a_vector_column_is_its_dimension() {
        let col = vector_column();
        let ColumnarValue::Array(out) =
            invoke_size(ColumnarValue::Array(col.clone()), col.data_type().clone()).unwrap()
        else {
            panic!("an array argument must give an array result");
        };
        let out = out.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(out.iter().collect::<Vec<_>>(), vec![Some(3), None, Some(3)]);
    }

    #[test]
    fn size_of_a_vector_scalar_is_its_dimension() {
        let col = vector_column();
        for (row, expected) in [(0, Some(3)), (1, None)] {
            let scalar = ScalarValue::try_from_array(&col, row).unwrap();
            assert_eq!(
                cypher_size_scalar(&scalar).unwrap(),
                ScalarValue::Int64(expected),
                "row {row}"
            );
        }
    }

    /// The unsupported-type error names the type and never prints the value:
    /// `{other:?}` used to dump every element into the message.
    #[test]
    fn size_error_names_the_type_not_the_value() {
        let err = cypher_size_scalar(&ScalarValue::Float64(Some(123_456.789))).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("size() is not supported"), "{msg}");
        assert!(msg.contains("Float64"), "{msg}");
        assert!(
            !msg.contains("123456"),
            "value leaked into the message: {msg}"
        );
    }

    fn invoke_vector_similarity(
        left: ColumnarValue,
        right: ColumnarValue,
        rows: usize,
    ) -> ArrayRef {
        use arrow::datatypes::Field;
        use datafusion::config::ConfigOptions;
        let arg_fields = [&left, &right]
            .iter()
            .map(|a| Arc::new(Field::new("v", a.data_type(), true)))
            .collect();
        let out = create_vector_similarity_udf()
            .invoke_with_args(ScalarFunctionArgs {
                args: vec![left, right],
                arg_fields,
                number_rows: rows,
                return_field: Arc::new(Field::new("score", DataType::Float64, true)),
                config_options: Arc::new(ConfigOptions::default()),
            })
            .unwrap();
        match out {
            ColumnarValue::Array(a) => a,
            ColumnarValue::Scalar(s) => s.to_array_of_size(rows).unwrap(),
        }
    }

    /// Two stored vectors are scored from their Arrow buffers. The scores are
    /// the ones `eval_similar_to_pure` gives the same vectors as `Value`s, bit
    /// for bit: NULL for a NULL row, 0.0 for a zero vector, and an f64 that is
    /// never narrowed.
    #[test]
    fn vector_similarity_of_stored_vectors_matches_the_value_path() {
        use arrow::datatypes::Float32Type;
        let rows: Vec<Option<Vec<f32>>> = vec![
            Some(vec![0.5, -1.0, 2.0]),
            None,
            Some(vec![0.0, 0.0, 0.0]),
            Some(vec![3.0, 4.0, 0.0]),
            Some(vec![f32::NAN, 1.0, 0.0]),
            Some(vec![f32::INFINITY, 1.0, 0.0]),
            Some(vec![0.1, 0.2, 0.3]),
        ];
        let column = |rows: &[Option<Vec<f32>>]| -> ArrayRef {
            Arc::new(arrow_array::FixedSizeListArray::from_iter_primitive::<
                Float32Type,
                _,
                _,
            >(
                rows.iter().map(|r| {
                    r.as_ref()
                        .map(|v| v.iter().copied().map(Some).collect::<Vec<_>>())
                }),
                3,
            ))
        };
        let to_value = |r: &Option<Vec<f32>>| r.clone().map_or(Value::Null, Value::Vector);
        let want = |a: &Option<Vec<f32>>, b: &Option<Vec<f32>>| {
            match crate::similar_to::eval_similar_to_pure(&to_value(a), &to_value(b)).unwrap() {
                Value::Null => None,
                Value::Float(f) => Some(f.to_bits()),
                other => panic!("unexpected score {other:?}"),
            }
        };
        let bits = |out: &ArrayRef| -> Vec<Option<u64>> {
            let out = out.as_any().downcast_ref::<Float64Array>().unwrap();
            out.iter().map(|s| s.map(f64::to_bits)).collect()
        };
        let n = rows.len();
        let rotated: Vec<_> = rows.iter().cycle().skip(3).take(n).cloned().collect();

        // Array against array.
        let out = invoke_vector_similarity(
            ColumnarValue::Array(column(&rows)),
            ColumnarValue::Array(column(&rotated)),
            n,
        );
        let expected: Vec<_> = rows.iter().zip(&rotated).map(|(a, b)| want(a, b)).collect();
        assert_eq!(bits(&out), expected);

        // A sliced array: its rows, not the parent's.
        let out = invoke_vector_similarity(
            ColumnarValue::Array(column(&rows).slice(2, 4)),
            ColumnarValue::Array(column(&rotated).slice(1, 4)),
            4,
        );
        let expected: Vec<_> = (0..4)
            .map(|i| want(&rows[2 + i], &rotated[1 + i]))
            .collect();
        assert_eq!(bits(&out), expected);

        // A scalar on either side, NULL included.
        for one in [Some(vec![0.0f32, 1.0, 0.0]), None] {
            let scalar = || {
                let list = column(std::slice::from_ref(&one));
                ColumnarValue::Scalar(ScalarValue::FixedSizeList(Arc::new(
                    list.as_any()
                        .downcast_ref::<arrow_array::FixedSizeListArray>()
                        .unwrap()
                        .clone(),
                )))
            };
            let out = invoke_vector_similarity(ColumnarValue::Array(column(&rows)), scalar(), n);
            let expected: Vec<_> = rows.iter().map(|a| want(a, &one)).collect();
            assert_eq!(bits(&out), expected, "array, scalar {one:?}");
            let out = invoke_vector_similarity(scalar(), ColumnarValue::Array(column(&rows)), n);
            let expected: Vec<_> = rows.iter().map(|a| want(&one, a)).collect();
            assert_eq!(bits(&out), expected, "scalar {one:?}, array");
        }

        // [3, 4, 0] against [0, 1, 0] is exactly 0.8, which `> 0.8` must reject.
        let out = invoke_vector_similarity(
            ColumnarValue::Array(column(&[Some(vec![3.0, 4.0, 0.0])])),
            ColumnarValue::Array(column(&[Some(vec![0.0, 1.0, 0.0])])),
            1,
        );
        assert_eq!(bits(&out), vec![Some(0.8f64.to_bits())]);
    }
}
