// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Float comparison and equivalence keys with openCypher semantics.
//!
//! Arrow's comparison kernels, and therefore DataFusion's native `=`, `<`,
//! hash grouping and `DISTINCT`, order `f64` by IEEE *total* order
//! (`f64::total_cmp`): `-0.0 < 0.0`, `NaN = NaN` (for equal bit patterns), a
//! NaN with its sign bit set sorts below `-inf`. openCypher
//! (CIP2016-06-14) compares floats numerically instead:
//!
//! * `-0.0 = 0.0`, and neither is less than the other;
//! * `NaN = x` is false and `NaN <> x` is true, for every number `x`
//!   including `NaN`; every `<`, `<=`, `>`, `>=` involving `NaN` is false;
//! * equivalence (grouping, `DISTINCT`) is equality, except that any two NaNs
//!   are equivalent.
//!
//! Rust's own `f64` operators implement exactly the comparison half, so
//! [`FloatCmp::apply`] is a thin dispatch over them. [`canonical_float`] is
//! the equivalence half: it maps every member of an equivalence class to one
//! bit pattern, so a bit-exact hash or comparison of the key groups by
//! Cypher equivalence.
//!
//! An integer compared with a float is compared exactly, by value, as
//! `uni_common::semantics` does; it is never widened to `f64`,
//! which rounds above 2^53.

use super::*;
use arrow::compute::kernels::cast::cast;
use std::borrow::Cow;
use uni_common::cypher_value_codec::handle::INTERN_MIN_BYTES;
use uni_common::cypher_value_codec::is_handle;

/// One of the six comparison operators, applied to two floats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FloatCmp {
    /// `=`
    Eq,
    /// `<>`
    NotEq,
    /// `<`
    Lt,
    /// `<=`
    LtEq,
    /// `>`
    Gt,
    /// `>=`
    GtEq,
}

impl FloatCmp {
    /// The operator for a DataFusion comparison operator, `None` otherwise.
    pub fn from_operator(op: datafusion::logical_expr::Operator) -> Option<Self> {
        use datafusion::logical_expr::Operator as O;
        Some(match op {
            O::Eq => Self::Eq,
            O::NotEq => Self::NotEq,
            O::Lt => Self::Lt,
            O::LtEq => Self::LtEq,
            O::Gt => Self::Gt,
            O::GtEq => Self::GtEq,
            _ => return None,
        })
    }

    /// Name of the UDF implementing this operator.
    ///
    /// Matched by name when the planner resolves its placeholder UDFs, so it
    /// must stay identical to what [`create_cypher_float_compare_udf`]
    /// registers.
    pub fn udf_name(self) -> &'static str {
        match self {
            Self::Eq => "_cypher_float_eq",
            Self::NotEq => "_cypher_float_not_eq",
            Self::Lt => "_cypher_float_lt",
            Self::LtEq => "_cypher_float_lt_eq",
            Self::Gt => "_cypher_float_gt",
            Self::GtEq => "_cypher_float_gt_eq",
        }
    }

    /// Every operator, for registration.
    pub const ALL: [Self; 6] = [
        Self::Eq,
        Self::NotEq,
        Self::Lt,
        Self::LtEq,
        Self::Gt,
        Self::GtEq,
    ];

    /// Compare `l` with `r` numerically.
    ///
    /// Rust's `f64` operators are IEEE comparisons, which is what openCypher
    /// specifies: `-0.0 == 0.0`, every ordering involving NaN is false, and
    /// `NaN != x` holds for every `x`.
    #[inline]
    pub fn apply(self, l: f64, r: f64) -> bool {
        match self {
            Self::Eq => l == r,
            Self::NotEq => l != r,
            Self::Lt => l < r,
            Self::LtEq => l <= r,
            Self::Gt => l > r,
            Self::GtEq => l >= r,
        }
    }
}

/// Map `f` to the one representative of its Cypher equivalence class.
///
/// `-0.0` becomes `0.0` and every NaN becomes [`f64::NAN`]; every other value
/// is returned unchanged. Two floats are equivalent exactly when their
/// canonical forms have the same bit pattern.
#[inline]
pub fn canonical_float(f: f64) -> f64 {
    if f == 0.0 {
        0.0
    } else if f.is_nan() {
        f64::NAN
    } else {
        f
    }
}

/// [`canonical_float`] for `f32`.
#[inline]
fn canonical_float32(f: f32) -> f32 {
    if f == 0.0 {
        0.0
    } else if f.is_nan() {
        f32::NAN
    } else {
        f
    }
}

/// Build the comparison UDF for `op`: `(Float64 | Int64, Float64 | Int64) ->
/// Boolean`.
///
/// `null` on either side gives `null`. The planner casts narrower integers to
/// `Int64` and `Float32` to `Float64` before calling it; an `Int64` operand is
/// kept, not widened, and compared with a float exactly
/// ([`FloatCmp::apply_int_float`]).
pub fn create_cypher_float_compare_udf(op: FloatCmp) -> ScalarUDF {
    use datafusion::logical_expr::TypeSignature;
    let pair = |l: DataType, r: DataType| TypeSignature::Exact(vec![l, r]);
    ScalarUDF::new_from_impl(CypherFloatCompareUdf {
        op,
        signature: Signature::one_of(
            vec![
                pair(DataType::Float64, DataType::Float64),
                pair(DataType::Int64, DataType::Float64),
                pair(DataType::Float64, DataType::Int64),
                pair(DataType::Int64, DataType::Int64),
            ],
            Volatility::Immutable,
        ),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CypherFloatCompareUdf {
    op: FloatCmp,
    signature: Signature,
}

/// One number, from either side of a comparison.
#[derive(Clone, Copy)]
enum Num {
    I(i64),
    F(f64),
}

impl FloatCmp {
    /// Compare an integer with a float exactly.
    ///
    /// The integer is not widened to `f64`, which rounds above 2^53 and made
    /// `9007199254740993 = 9007199254740992.0` true. A NaN float is
    /// incomparable: every operator is false except `<>`.
    #[inline]
    pub fn apply_int_float(self, i: i64, f: f64) -> bool {
        if f.is_nan() {
            return self == Self::NotEq;
        }
        self.holds(uni_common::cmp_i64_f64(i, f))
    }

    /// Whether `ord` (left against right) satisfies this operator.
    #[inline]
    fn holds(self, ord: std::cmp::Ordering) -> bool {
        use std::cmp::Ordering as O;
        match self {
            Self::Eq => ord == O::Equal,
            Self::NotEq => ord != O::Equal,
            Self::Lt => ord == O::Less,
            Self::LtEq => ord != O::Greater,
            Self::Gt => ord == O::Greater,
            Self::GtEq => ord != O::Less,
        }
    }

    /// The operator with its operands swapped: `a op b` is `b op.flip() a`.
    #[inline]
    pub fn flip(self) -> Self {
        match self {
            Self::Eq => Self::Eq,
            Self::NotEq => Self::NotEq,
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
        }
    }

    #[inline]
    fn apply_num(self, l: Num, r: Num) -> bool {
        match (l, r) {
            (Num::F(l), Num::F(r)) => self.apply(l, r),
            (Num::I(l), Num::I(r)) => self.holds(l.cmp(&r)),
            (Num::I(i), Num::F(f)) => self.apply_int_float(i, f),
            (Num::F(f), Num::I(i)) => self.flip().apply_int_float(i, f),
        }
    }
}

/// The argument as an `Int64Array` or `Float64Array`, or as a scalar number.
enum NumArg {
    Ints(Int64Array),
    Floats(Float64Array),
    Scalar(Option<Num>),
}

impl NumArg {
    /// Row `i`'s number, `None` for a null.
    #[inline]
    fn get(&self, i: usize) -> Option<Num> {
        match self {
            Self::Ints(a) => a.is_valid(i).then(|| Num::I(a.value(i))),
            Self::Floats(a) => a.is_valid(i).then(|| Num::F(a.value(i))),
            Self::Scalar(s) => *s,
        }
    }
}

fn num_arg(arg: &ColumnarValue, name: &str) -> DFResult<NumArg> {
    let err = |dt: &DataType| {
        datafusion::error::DataFusionError::Execution(format!(
            "{name}(): expected a number, got {dt}"
        ))
    };
    match arg {
        ColumnarValue::Array(a) => {
            if a.data_type().is_integer() {
                let a = cast(a, &DataType::Int64)?;
                let a = a
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| err(a.data_type()))?;
                Ok(NumArg::Ints(a.clone()))
            } else {
                let a = cast(a, &DataType::Float64)?;
                let a = a
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| err(a.data_type()))?;
                Ok(NumArg::Floats(a.clone()))
            }
        }
        ColumnarValue::Scalar(s) if s.data_type().is_integer() => {
            match s.cast_to(&DataType::Int64)? {
                ScalarValue::Int64(v) => Ok(NumArg::Scalar(v.map(Num::I))),
                other => Err(err(&other.data_type())),
            }
        }
        ColumnarValue::Scalar(s) => match s.cast_to(&DataType::Float64)? {
            ScalarValue::Float64(v) => Ok(NumArg::Scalar(v.map(Num::F))),
            other => Err(err(&other.data_type())),
        },
    }
}

impl ScalarUDFImpl for CypherFloatCompareUdf {
    fn name(&self) -> &str {
        self.op.udf_name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let name = self.op.udf_name();
        let [l, r] = args.args.as_slice() else {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "{name}(): requires 2 arguments"
            )));
        };
        let op = self.op;
        let (l, r) = (num_arg(l, name)?, num_arg(r, name)?);
        if let (NumArg::Scalar(l), NumArg::Scalar(r)) = (&l, &r) {
            let v = l.zip(*r).map(|(l, r)| op.apply_num(l, r));
            return Ok(ColumnarValue::Scalar(ScalarValue::Boolean(v)));
        }
        let out = match (&l, &r) {
            // The common case keeps the vectorized kernel.
            (NumArg::Floats(a), NumArg::Floats(b)) => {
                BooleanArray::from_binary(a, b, |l, r| op.apply(l, r))
            }
            (NumArg::Floats(a), NumArg::Scalar(Some(Num::F(s)))) => {
                BooleanArray::from_unary(a, |v| op.apply(v, *s))
            }
            (NumArg::Scalar(Some(Num::F(s))), NumArg::Floats(a)) => {
                BooleanArray::from_unary(a, |v| op.apply(*s, v))
            }
            _ => (0..args.number_rows)
                .map(|i| Some(op.apply_num(l.get(i)?, r.get(i)?)))
                .collect(),
        };
        Ok(ColumnarValue::Array(Arc::new(out)))
    }
}

/// Build the `_cypher_float_key` UDF: a float's equivalence-class key.
///
/// `Float64 -> Float64` and `Float32 -> Float32`, through
/// [`canonical_float`]. Grouping, `DISTINCT` and `UNION` key a float column
/// on it so `-0.0` and `0.0` form one group, and every NaN one. The type is
/// preserved so wrapping a group key does not change the output schema.
pub fn create_cypher_float_key_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherFloatKeyUdf {
        signature: Signature::uniform(
            1,
            vec![DataType::Float64, DataType::Float32],
            Volatility::Immutable,
        ),
    })
}

/// Name of the UDF [`create_cypher_float_key_udf`] builds.
pub const CYPHER_FLOAT_KEY_UDF: &str = "_cypher_float_key";

#[derive(Debug, PartialEq, Eq, Hash)]
struct CypherFloatKeyUdf {
    signature: Signature,
}

impl ScalarUDFImpl for CypherFloatKeyUdf {
    fn name(&self) -> &str {
        CYPHER_FLOAT_KEY_UDF
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(arg_types.first().cloned().unwrap_or(DataType::Float64))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_float_key(): requires 1 argument".to_string(),
            ));
        };
        match arg {
            ColumnarValue::Scalar(ScalarValue::Float64(v)) => Ok(ColumnarValue::Scalar(
                ScalarValue::Float64(v.map(canonical_float)),
            )),
            ColumnarValue::Scalar(ScalarValue::Float32(v)) => Ok(ColumnarValue::Scalar(
                ScalarValue::Float32(v.map(canonical_float32)),
            )),
            ColumnarValue::Array(a) => {
                if let Some(a) = a.as_any().downcast_ref::<Float64Array>() {
                    let out: Float64Array = a.unary(canonical_float);
                    Ok(ColumnarValue::Array(Arc::new(out)))
                } else if let Some(a) = a.as_any().downcast_ref::<Float32Array>() {
                    let out: Float32Array = a.unary(canonical_float32);
                    Ok(ColumnarValue::Array(Arc::new(out)))
                } else {
                    Err(datafusion::error::DataFusionError::Execution(format!(
                        "_cypher_float_key(): expected a float array, got {}",
                        a.data_type()
                    )))
                }
            }
            other => Err(datafusion::error::DataFusionError::Execution(format!(
                "_cypher_float_key(): expected a float, got {other:?}"
            ))),
        }
    }
}

/// The first byte of a grouping key that is not a value's own encoding.
///
/// No codec tag has either value, so such a key equals no encoding.
const BUILT_KEY: u8 = 0xFE;
const DIGEST_KEY: u8 = 0xFF;

/// The grouping key of an encoded value, or `None` for null.
///
/// Two values have one key exactly when they are equivalent
/// ([`uni_common::semantics::equivalence_key`]). Text, booleans, bytes,
/// integers and temporal values without a zone have one encoding each, so
/// theirs is the key, borrowed, and nothing is decoded; a float an integer
/// equals is keyed as the integer. Any other value is keyed by the semantics
/// module, and so is a long text. Bytes that do not decode are their own key.
///
/// A null has no key however it is written: as the codec's null, or as the
/// empty cell of a deleted row. It is then one group with a null cell, and
/// `count(DISTINCT x)` passes it over.
///
/// A key of [`INTERN_MIN_BYTES`] or more is replaced by its digest, whether the
/// value came inline or as a handle. The key of a handle is computed once and
/// kept beside the value, so grouping on a carried list reads it once, not once
/// per row.
///
/// # Errors
///
/// For a handle that does not resolve.
pub fn canonical_cypher_value_key(bytes: &[u8]) -> DFResult<Option<Cow<'_, [u8]>>> {
    use uni_common::cypher_value_codec::{decode, resolve_handle};

    let external =
        |e: uni_common::UniError| datafusion::error::DataFusionError::External(Box::new(e));
    // Asked first, because `bytes` may be opaque: only this process's own
    // handles are resolved.
    if is_handle(bytes)
        && let Some(entry) = resolve_handle(bytes).map_err(external)?
    {
        // No key is empty, so an empty one says that the value is null.
        let key = entry
            .group_key(|value| built_key(&value).unwrap_or_default())
            .map_err(external)?;
        return Ok((!key.is_empty()).then(|| Cow::Owned(key.to_vec())));
    }
    if holds_null(bytes) {
        return Ok(None);
    }
    if !may_need_key(bytes) {
        return Ok(Some(Cow::Borrowed(bytes)));
    }
    Ok(match decode(bytes) {
        Ok(value) => built_key(&value).map(Cow::Owned),
        Err(_) => Some(Cow::Borrowed(bytes)),
    })
}

/// Whether a cell that is not null holds a null all the same: the codec's, or
/// nothing at all, which fills a deleted row.
fn holds_null(bytes: &[u8]) -> bool {
    bytes.is_empty() || uni_common::cypher_value_codec::is_null(bytes)
}

/// The grouping key of `value`, the same however the value was carried; `None`
/// for null.
fn built_key(value: &Value) -> Option<Vec<u8>> {
    use uni_common::TemporalValue as T;
    use uni_common::cypher_value_codec::encode;

    let integer = match value {
        Value::Null => return None,
        Value::Float(f) => uni_common::f64_to_exact_i64(*f),
        _ => None,
    };
    let own = match value {
        // These kinds are the ones `may_need_key` answers `false` for.
        Value::Bool(_)
        | Value::Int(_)
        | Value::String(_)
        | Value::Bytes(_)
        | Value::Temporal(
            T::Date { .. } | T::LocalTime { .. } | T::LocalDateTime { .. } | T::Duration { .. },
        ) => encode(value),
        _ => match integer {
            Some(i) => encode(&Value::Int(i)),
            None => {
                let mut key = vec![BUILT_KEY];
                uni_common::semantics::push_key(value, &mut key);
                key
            }
        },
    };
    if own.len() < INTERN_MIN_BYTES {
        return Some(own);
    }
    let mut key = Vec::with_capacity(1 + blake3::OUT_LEN);
    key.push(DIGEST_KEY);
    key.extend_from_slice(blake3::hash(&own).as_bytes());
    Some(key)
}

/// Whether the key of the value in `bytes` may differ from `bytes`, or be
/// missing because the value is null.
fn may_need_key(bytes: &[u8]) -> bool {
    use uni_common::cypher_value_codec::{
        TAG_BOOL, TAG_BYTES, TAG_DATE, TAG_DURATION, TAG_INT, TAG_LOCALDATETIME, TAG_LOCALTIME,
        TAG_STRING,
    };
    bytes.len() >= INTERN_MIN_BYTES
        || !matches!(
            bytes.first(),
            Some(
                &(TAG_BOOL
                    | TAG_INT
                    | TAG_STRING
                    | TAG_BYTES
                    | TAG_DATE
                    | TAG_LOCALTIME
                    | TAG_LOCALDATETIME
                    | TAG_DURATION)
            )
        )
}

/// Name of the UDF [`create_cypher_value_key_udf`] builds.
pub const CYPHER_VALUE_KEY_UDF: &str = "_cypher_value_key";

/// Build the `_cypher_value_key` UDF: any value to its grouping key, a
/// `LargeBinary`, the counterpart of `_cypher_float_key` for values without a
/// type-preserving key.
///
/// An encoded value goes through [`canonical_cypher_value_key`]. A native list,
/// vector, map or zoned datetime ([`nested_value_needs_key`]) is keyed as the
/// value it holds, whose native form differs between equivalent values. A null
/// has a null key.
pub fn create_cypher_value_key_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CypherValueKeyUdf {
        signature: Signature::any(1, Volatility::Immutable),
    })
}

/// Whether a typed column other than an encoded one is grouped on by
/// `_cypher_value_key`.
///
/// It is when two different cells may hold equivalent values: a datetime or a
/// time with an offset, and a list, vector or map with a float, an encoded value
/// or one of those inside. The cells of one column that hold one entity are the
/// same, so an entity and a path are grouped on as they are, and so is any type
/// that [`uni_common::semantics::key_domain`] names. A float itself has
/// `_cypher_float_key`.
#[must_use]
pub fn nested_value_needs_key(t: &DataType) -> bool {
    use uni_common::core::schema::{is_datetime_struct, is_sparse_vector_struct, is_time_struct};
    fn varies(t: &DataType) -> bool {
        matches!(
            t,
            DataType::LargeBinary | DataType::Float64 | DataType::Float32
        ) || nested_value_needs_key(t)
    }
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            varies(f.data_type())
        }
        DataType::Struct(fields) => {
            let has = |name| fields.find(name).is_some();
            if has("_vid") || has("_eid") || uni_common::arrow_value::is_path_layout(fields) {
                return false;
            }
            is_datetime_struct(t)
                || is_time_struct(t)
                || is_sparse_vector_struct(t)
                || fields.iter().any(|f| varies(f.data_type()))
        }
        _ => false,
    }
}

/// The key of row `row` of a column that is not encoded.
fn typed_cell_key(array: &ArrayRef, row: usize) -> DFResult<Option<Vec<u8>>> {
    if array.is_null(row) {
        return Ok(None);
    }
    Ok(built_key(&get_value_from_array(array, row, None)?))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CypherValueKeyUdf {
    signature: Signature,
}

impl ScalarUDFImpl for CypherValueKeyUdf {
    fn name(&self) -> &str {
        CYPHER_VALUE_KEY_UDF
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::LargeBinary)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return Err(datafusion::error::DataFusionError::Execution(
                "_cypher_value_key(): requires 1 argument".to_string(),
            ));
        };
        match arg {
            ColumnarValue::Scalar(ScalarValue::LargeBinary(v)) => {
                let key = match v {
                    Some(b) => canonical_cypher_value_key(b)?.map(Cow::into_owned),
                    None => None,
                };
                Ok(ColumnarValue::Scalar(ScalarValue::LargeBinary(key)))
            }
            ColumnarValue::Array(array) => {
                let Some(a) = array.as_any().downcast_ref::<LargeBinaryArray>() else {
                    let keys = (0..array.len())
                        .map(|row| typed_cell_key(array, row))
                        .collect::<DFResult<LargeBinaryArray>>()?;
                    return Ok(ColumnarValue::Array(Arc::new(keys)));
                };
                if !a.iter().flatten().any(may_need_key) {
                    return Ok(ColumnarValue::Array(Arc::new(a.clone())));
                }
                let out: LargeBinaryArray = a
                    .iter()
                    .map(|v| v.map_or(Ok(None), canonical_cypher_value_key))
                    .collect::<DFResult<_>>()?;
                Ok(ColumnarValue::Array(Arc::new(out)))
            }
            ColumnarValue::Scalar(other) => Ok(ColumnarValue::Scalar(ScalarValue::LargeBinary(
                typed_cell_key(&other.to_array_of_size(1)?, 0)?,
            ))),
        }
    }
}

/// Name of the aggregate [`create_cypher_first_seen_udaf`] builds.
pub const CYPHER_FIRST_SEEN_UDAF: &str = "_cypher_first_seen";

/// Build the `_cypher_first_seen` aggregate: the first value its group saw.
///
/// Grouping on [`canonical_cypher_value_key`] makes `1` and `1.0` one group,
/// but the key itself is not a value the query produced. openCypher keeps one
/// of the equal values; uni keeps the first one seen, so
/// `UNWIND [1.0, 1] AS x RETURN DISTINCT x` is `1.0`. A `CypherValue` group key
/// is grouped on its canonical key and emitted through this aggregate over the
/// original column. The output field is the input field, metadata included. A
/// null comes out as a null cell, however it was encoded.
pub fn create_cypher_first_seen_udaf() -> datafusion::logical_expr::AggregateUDF {
    datafusion::logical_expr::AggregateUDF::from(CypherFirstSeenUdaf {
        signature: Signature::any(1, Volatility::Immutable),
    })
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct CypherFirstSeenUdaf {
    signature: Signature,
}

impl datafusion::logical_expr::AggregateUDFImpl for CypherFirstSeenUdaf {
    fn name(&self) -> &str {
        CYPHER_FIRST_SEEN_UDAF
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> DFResult<DataType> {
        Ok(args.first().cloned().unwrap_or(DataType::LargeBinary))
    }

    fn return_field(
        &self,
        args: &[arrow::datatypes::FieldRef],
    ) -> DFResult<arrow::datatypes::FieldRef> {
        args.first().cloned().ok_or_else(|| {
            datafusion::error::DataFusionError::Plan(format!(
                "{CYPHER_FIRST_SEEN_UDAF}(): requires 1 argument"
            ))
        })
    }

    fn accumulator(
        &self,
        acc_args: datafusion::logical_expr::function::AccumulatorArgs,
    ) -> DFResult<Box<dyn datafusion::logical_expr::Accumulator>> {
        Ok(Box::new(FirstSeenAccumulator {
            first: None,
            absent: ScalarValue::try_from(acc_args.return_field.data_type())?,
            encoded: !is_raw_bytes(&acc_args.return_field),
        }))
    }

    fn state_fields(
        &self,
        args: datafusion::logical_expr::function::StateFieldsArgs,
    ) -> DFResult<Vec<arrow::datatypes::FieldRef>> {
        Ok(vec![
            Arc::new(arrow::datatypes::Field::new(
                format!("{}_value", args.name),
                args.return_field.data_type().clone(),
                true,
            )),
            Arc::new(arrow::datatypes::Field::new(
                format!("{}_seen", args.name),
                DataType::Boolean,
                false,
            )),
        ])
    }
}

/// The first value of the group: `None` until a row arrives, then the row's
/// value, which may be a null.
#[derive(Debug)]
struct FirstSeenAccumulator {
    first: Option<ScalarValue>,
    /// The null of the column's type, for a group no row reached.
    absent: ScalarValue,
    /// Whether a `LargeBinary` cell is an encoded value rather than raw bytes.
    encoded: bool,
}

impl FirstSeenAccumulator {
    /// Row `row` of `array`, holding none of the batch it came from.
    fn owned(&self, array: &ArrayRef, row: usize) -> DFResult<ScalarValue> {
        let mut value = ScalarValue::try_from_array(array, row)?;
        if self.encoded
            && let ScalarValue::LargeBinary(Some(bytes)) = &value
            && holds_null(bytes)
        {
            return Ok(self.absent.clone());
        }
        value.compact();
        Ok(value)
    }
}

impl datafusion::logical_expr::Accumulator for FirstSeenAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        if self.first.is_none()
            && let Some(arr) = values.first()
            && !arr.is_empty()
        {
            self.first = Some(self.owned(arr, 0)?);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        if self.first.is_some() {
            return Ok(());
        }
        let [values, seen] = states else {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "{CYPHER_FIRST_SEEN_UDAF}(): expected 2 state columns"
            )));
        };
        let seen = seen
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Execution(format!(
                    "{CYPHER_FIRST_SEEN_UDAF}(): expected a Boolean state"
                ))
            })?;
        if let Some(i) = (0..seen.len()).find(|&i| seen.is_valid(i) && seen.value(i)) {
            self.first = Some(self.owned(values, i)?);
        }
        Ok(())
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        let seen = ScalarValue::Boolean(Some(self.first.is_some()));
        Ok(vec![self.evaluate()?, seen])
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        Ok(self.first.clone().unwrap_or_else(|| self.absent.clone()))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.first.as_ref().map_or(0, ScalarValue::size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key_of(array: ArrayRef) -> Vec<Option<Vec<u8>>> {
        let rows = array.len();
        let udf = create_cypher_value_key_udf();
        let out = udf
            .invoke_with_args(datafusion::logical_expr::ScalarFunctionArgs {
                arg_fields: vec![Arc::new(arrow::datatypes::Field::new(
                    "v",
                    array.data_type().clone(),
                    true,
                ))],
                args: vec![ColumnarValue::Array(array)],
                number_rows: rows,
                return_field: Arc::new(arrow::datatypes::Field::new(
                    "k",
                    DataType::LargeBinary,
                    true,
                )),
                config_options: Arc::new(datafusion::config::ConfigOptions::default()),
            })
            .expect("keyed")
            .into_array(rows)
            .expect("array");
        let out = out
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .expect("LargeBinary");
        out.iter().map(|k| k.map(<[u8]>::to_vec)).collect()
    }

    /// Equal lists have one key however each is carried: interned apart, inline,
    /// or inside a native list, on either side of the interning threshold.
    #[test]
    fn equal_values_have_one_key_however_carried() {
        use uni_common::cypher_value_codec::{encode, handle::HandleScope};
        let scope = HandleScope::default();
        for n in [2i64, 1_000] {
            let ints = uni_common::Value::List((0..n).map(uni_common::Value::Int).collect());
            let floats = uni_common::Value::List(
                (0..n).map(|i| uni_common::Value::Float(i as f64)).collect(),
            );
            let other = uni_common::Value::List((1..=n).map(uni_common::Value::Int).collect());
            let blobs = [
                scope.intern_encoded(encode(&ints)),
                scope.intern_encoded(encode(&ints)),
                encode(&ints),
                encode(&floats),
                encode(&other),
            ];
            let flat: ArrayRef = Arc::new(LargeBinaryArray::from_iter_values(&blobs));
            let field = Arc::new(arrow::datatypes::Field::new(
                "item",
                DataType::LargeBinary,
                true,
            ));
            let nested: ArrayRef = Arc::new(arrow::array::ListArray::new(
                field,
                arrow::buffer::OffsetBuffer::from_lengths([1; 5]),
                Arc::clone(&flat),
                None,
            ));
            assert!(nested_value_needs_key(nested.data_type()));
            for column in [flat, nested] {
                let keys = key_of(column);
                assert!(keys[..4].iter().all(|k| *k == keys[0]), "{n}: {keys:?}");
                assert_ne!(keys[4], keys[0], "{n}");
            }
        }
    }

    /// Entities, and lists and maps of plain cells, group on their own cells.
    #[test]
    fn entities_and_plain_lists_group_as_they_are() {
        use arrow::datatypes::{Field, Fields};
        let list = |t| DataType::List(Arc::new(Field::new("item", t, true)));
        let row = |names: &[(&str, DataType)]| {
            DataType::Struct(
                names
                    .iter()
                    .map(|(n, t)| Field::new(*n, t.clone(), true))
                    .collect::<Fields>(),
            )
        };
        let entity = row(&[("_vid", DataType::UInt64), ("p", DataType::LargeBinary)]);
        for plain in [
            entity.clone(),
            list(entity),
            list(DataType::Int64),
            row(&[("a", DataType::Utf8)]),
        ] {
            assert!(!nested_value_needs_key(&plain), "{plain}");
        }
        for keyed in [
            list(DataType::LargeBinary),
            list(DataType::Float64),
            row(&[("l", list(DataType::LargeBinary))]),
            row(&[("a", DataType::Float64), ("b", DataType::Int64)]),
            // One instant is written with many offsets.
            DataType::Struct(uni_common::core::schema::datetime_struct_fields()),
            list(DataType::Struct(
                uni_common::core::schema::datetime_struct_fields(),
            )),
        ] {
            assert!(nested_value_needs_key(&keyed), "{keyed}");
        }
    }

    /// A null has no key, whether it is a null cell, the codec's null or the
    /// empty cell of a deleted row; a list holding one has.
    #[test]
    fn a_null_has_no_key_however_encoded() {
        use uni_common::cypher_value_codec::encode;
        let null = encode(&Value::Null);
        let list = encode(&Value::List(vec![Value::Null]));
        let cells: [Option<&[u8]>; 4] = [None, Some(&null), Some(&[]), Some(&list)];
        let blobs: ArrayRef = Arc::new(LargeBinaryArray::from_iter(cells));
        let keys = key_of(blobs);
        assert_eq!(keys[..3], [None, None, None]);
        assert!(keys[3].is_some());
        // No other cell of this column needs a key.
        let plain: ArrayRef = Arc::new(LargeBinaryArray::from_iter([
            Some(encode(&Value::Int(1))),
            Some(null),
        ]));
        let keys = key_of(plain);
        assert_eq!(keys, [Some(encode(&Value::Int(1))), None]);
    }

    const SAMPLES: [f64; 8] = [
        -0.0,
        0.0,
        1.0,
        -1.5,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::NAN,
        -f64::NAN,
    ];

    /// The comparison agrees with the semantics module on every pair of samples.
    #[test]
    fn comparison_matches_the_value_level_reference() {
        use uni_common::semantics::equals;
        for l in SAMPLES {
            for r in SAMPLES {
                let (lv, rv) = (Value::Float(l), Value::Float(r));
                assert_eq!(
                    Some(FloatCmp::Eq.apply(l, r)),
                    equals(&lv, &rv),
                    "{l} = {r}"
                );
                assert_eq!(FloatCmp::NotEq.apply(l, r), !FloatCmp::Eq.apply(l, r));
            }
        }
        assert!(FloatCmp::Eq.apply(-0.0, 0.0));
        assert!(!FloatCmp::Lt.apply(-0.0, 0.0));
        assert!(!FloatCmp::Eq.apply(f64::NAN, f64::NAN));
        assert!(FloatCmp::NotEq.apply(f64::NAN, f64::NAN));
        for op in [FloatCmp::Lt, FloatCmp::LtEq, FloatCmp::Gt, FloatCmp::GtEq] {
            assert!(!op.apply(f64::NAN, 1.0));
            assert!(!op.apply(-f64::NAN, 1.0));
            assert!(!op.apply(1.0, f64::NAN));
        }
    }

    /// Two samples share a key bit pattern exactly when they are equivalent:
    /// equal, or both NaN.
    #[test]
    fn key_is_one_bit_pattern_per_equivalence_class() {
        for l in SAMPLES {
            for r in SAMPLES {
                let equivalent = l == r || (l.is_nan() && r.is_nan());
                assert_eq!(
                    canonical_float(l).to_bits() == canonical_float(r).to_bits(),
                    equivalent,
                    "{l} vs {r}"
                );
            }
        }
    }

    /// Equivalent numbers have one key at any depth; an integer is its own.
    #[test]
    fn cypher_value_key_canonicalizes_nested_floats() {
        use uni_common::cypher_value_codec::encode;
        let key = |v: &Value| {
            let b = encode(v);
            canonical_cypher_value_key(&b).unwrap().map(Cow::into_owned)
        };
        assert_eq!(key(&Value::Float(-0.0)), key(&Value::Float(0.0)));
        assert_eq!(key(&Value::Float(-f64::NAN)), key(&Value::Float(f64::NAN)));
        assert_eq!(
            key(&Value::List(vec![
                Value::Float(-0.0),
                Value::String("a".into())
            ])),
            key(&Value::List(vec![
                Value::Float(0.0),
                Value::String("a".into())
            ]))
        );
        assert_ne!(key(&Value::Float(1.0)), key(&Value::Float(-1.0)));
        assert!(matches!(
            canonical_cypher_value_key(&encode(&Value::Int(3))).unwrap(),
            Some(Cow::Borrowed(_))
        ));
        assert_eq!(key(&Value::Float(3.0)), key(&Value::Int(3)));
        assert_ne!(key(&Value::Float(2.5)), key(&Value::Float(3.5)));
    }

    /// The key of an encoded value agrees with the semantics module: two values
    /// share one exactly when they are equivalent.
    #[test]
    fn a_grouping_key_is_the_equivalence_class() {
        use std::collections::HashMap;
        use uni_common::TemporalValue as T;
        use uni_common::cypher_value_codec::encode;
        use uni_common::semantics::equivalence_key;

        let datetime = |nanos_since_epoch, offset_seconds, zone: Option<&str>| {
            Value::Temporal(T::DateTime {
                nanos_since_epoch,
                offset_seconds,
                timezone_name: zone.map(str::to_string),
            })
        };
        let time = |nanos_since_midnight, offset_seconds| {
            Value::Temporal(T::Time {
                nanos_since_midnight,
                offset_seconds,
            })
        };
        const HOUR: i64 = 3_600_000_000_000;
        let point = |z: Option<Value>| {
            let mut map = HashMap::from([
                ("type".to_string(), Value::String("Point".into())),
                ("crs".to_string(), Value::String("cartesian".into())),
                ("x".to_string(), Value::Float(1.0)),
                ("y".to_string(), Value::Float(2.0)),
            ]);
            map.extend(z.map(|z| ("z".to_string(), z)));
            Value::Map(map)
        };
        let mut values = vec![
            Value::Null,
            Value::Bool(true),
            Value::Int(0),
            Value::Int(1),
            Value::Float(1.0),
            Value::Float(-0.0),
            Value::Float(f64::NAN),
            Value::Float(-f64::NAN),
            Value::Float(1e300),
            Value::String("1".into()),
            Value::String("2020-01-01T00:00Z".into()),
            Value::String("x".repeat(2 * INTERN_MIN_BYTES)),
            Value::Bytes(vec![1]),
            datetime(0, 0, None),
            datetime(0, 3600, Some("Europe/Paris")),
            datetime(1, 0, None),
            Value::Temporal(T::LocalDateTime {
                nanos_since_epoch: 0,
            }),
            time(HOUR, 3600),
            time(2 * HOUR, 7200),
            time(HOUR, 0),
            point(None),
            point(Some(Value::Null)),
            Value::Map(HashMap::from([("_vid".to_string(), Value::Int(7))])),
        ];
        let nested: Vec<Value> = values
            .iter()
            .map(|v| Value::List(vec![v.clone()]))
            .collect();
        values.extend(nested);
        let key = |v: &Value| {
            let bytes = encode(v);
            canonical_cypher_value_key(&bytes)
                .unwrap()
                .map(Cow::into_owned)
        };
        for a in &values {
            for b in &values {
                assert_eq!(
                    key(a) == key(b),
                    equivalence_key(a) == equivalence_key(b),
                    "{a:?} and {b:?}"
                );
            }
        }
    }

    /// The array paths, scalar-on-either-side included, propagate nulls.
    #[test]
    fn udf_handles_arrays_scalars_and_nulls() {
        use arrow_schema::Field;
        let udf = create_cypher_float_compare_udf(FloatCmp::Eq);
        let arr: ArrayRef = Arc::new(Float64Array::from(vec![Some(-0.0), None, Some(f64::NAN)]));
        let run = |l: ColumnarValue, r: ColumnarValue| {
            let field = Arc::new(Field::new("x", DataType::Float64, true));
            udf.invoke_with_args(ScalarFunctionArgs {
                args: vec![l, r],
                arg_fields: vec![field.clone(), field],
                number_rows: 3,
                return_field: Arc::new(Field::new("r", DataType::Boolean, true)),
                config_options: Arc::new(datafusion::config::ConfigOptions::default()),
            })
            .unwrap()
            .into_array(3)
            .unwrap()
        };
        let zero = ColumnarValue::Scalar(ScalarValue::Float64(Some(0.0)));
        let want = BooleanArray::from(vec![Some(true), None, Some(false)]);
        let got = run(ColumnarValue::Array(arr.clone()), zero.clone());
        assert_eq!(got.as_any().downcast_ref::<BooleanArray>().unwrap(), &want);
        let got = run(zero, ColumnarValue::Array(arr.clone()));
        assert_eq!(got.as_any().downcast_ref::<BooleanArray>().unwrap(), &want);
        let got = run(ColumnarValue::Array(arr.clone()), ColumnarValue::Array(arr));
        assert_eq!(
            got.as_any().downcast_ref::<BooleanArray>().unwrap(),
            &BooleanArray::from(vec![Some(true), None, Some(false)])
        );
        let null = ColumnarValue::Scalar(ScalarValue::Float64(None));
        let got = run(
            null,
            ColumnarValue::Array(Arc::new(Float64Array::from(vec![1.0; 3]))),
        );
        assert_eq!(got.null_count(), 3);
    }
}
