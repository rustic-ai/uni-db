// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The value-conversion contract at every plugin and user-function boundary.
//!
//! A plugin declares the Arrow type of each argument it takes and of each
//! value it returns ([`ArgType::Primitive`]). Values crossing that boundary in
//! either direction follow one rule, whichever surface they cross (scalar
//! function, aggregate, window function, procedure, Locy predicate or
//! generator, declared function) and whichever loader built the plugin:
//!
//! - a value the declared type represents exactly is converted to it: any
//!   integer or float width to a declared numeric type when every value of the
//!   source type fits ([`Conversion::Widen`]), any string type to a declared
//!   string type, a NULL column;
//! - a conversion that holds only for some values (`Int64` to `Int32`, an
//!   integral `Float64` to `Int64`, an integer past the float mantissa) is
//!   checked value by value ([`Conversion::Checked`]); the first value that
//!   does not survive the round trip unchanged is a
//!   `TypeError: InvalidArgumentValue` (an argument) or
//!   `TypeError: InvalidReturnValue` (a result) naming the callee, the
//!   position, the value and both types;
//! - a schemaless value (the `CypherValue` transport, `LargeBinary`) is decoded
//!   and converted value by value under the same rules
//!   ([`Conversion::Decode`]);
//! - a type no value of which converts (a string where a number is declared, a
//!   number where a string is declared, a list where a boolean is declared) is
//!   [`Conversion::Refused`]: `SyntaxError: InvalidArgumentType` when the
//!   argument types are known at planning ([`check_arg_types`]), otherwise
//!   `TypeError: InvalidArgumentType` / `TypeError: InvalidReturnType` when the
//!   value arrives.
//!
//! Nothing is truncated, rounded or turned into NULL: a value either arrives as
//! itself in the declared type or the call fails with a typed error.
//!
//! Arguments and results declared `CypherValue`, `Vector` or not declared at
//! all pass through unchanged, except that an interned value arrives whole
//! ([`crate::handles`]).

use std::fmt;

use arrow::array::{Array, ArrayRef, LargeBinaryArray};
use arrow::compute::{CastOptions, cast_with_options};
use arrow_schema::DataType;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::ColumnarValue;
use datafusion::scalar::ScalarValue;
use uni_common::Value;
use uni_common::arrow_value::{CellType, cell_to_value};

use crate::errors::FnError;
use crate::traits::scalar::ArgType;

// Rust guideline compliant

/// The kind of callable a value crosses into or out of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CalleeKind {
    /// A plugin scalar function (any loader).
    Function,
    /// A function declared from Cypher with `uni.plugin.declareFunction`.
    DeclaredFunction,
    /// A plugin aggregate function.
    Aggregate,
    /// An aggregate declared from Cypher with `uni.plugin.declareAggregate`.
    DeclaredAggregate,
    /// A plugin window function.
    Window,
    /// A plugin procedure.
    Procedure,
    /// A Locy predicate.
    Predicate,
    /// A Locy generator.
    Generator,
}

/// The callable a value crosses into or out of, for error messages.
#[derive(Debug, Clone, Copy)]
pub struct Callee<'a> {
    /// What kind of callable it is.
    pub kind: CalleeKind,
    /// The name the query wrote, or the registered qualified name.
    pub name: &'a str,
}

impl<'a> Callee<'a> {
    /// A plugin scalar function named `name`.
    #[must_use]
    pub fn function(name: &'a str) -> Self {
        Self {
            kind: CalleeKind::Function,
            name,
        }
    }

    /// A callable of `kind` named `name`.
    #[must_use]
    pub fn new(kind: CalleeKind, name: &'a str) -> Self {
        Self { kind, name }
    }
}

impl fmt::Display for Callee<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self.kind {
            CalleeKind::Function => "plugin function",
            CalleeKind::DeclaredFunction => "declared function",
            CalleeKind::Aggregate => "plugin aggregate",
            CalleeKind::DeclaredAggregate => "declared aggregate",
            CalleeKind::Window => "plugin window function",
            CalleeKind::Procedure => "procedure",
            CalleeKind::Predicate => "Locy predicate",
            CalleeKind::Generator => "Locy generator",
        };
        write!(f, "{kind} `{}`", self.name)
    }
}

/// Which declared value a conversion is for.
#[derive(Debug, Clone, Copy)]
pub enum Slot<'a> {
    /// Positional argument `n` (zero-based).
    Arg(usize),
    /// A named argument at position `n` (zero-based).
    NamedArg(usize, &'a str),
    /// The single result of a function or aggregate.
    Result,
    /// A named output column (a procedure yield, a generator output).
    Output(&'a str),
}

impl Slot<'_> {
    fn is_result(self) -> bool {
        matches!(self, Slot::Result | Slot::Output(_))
    }
}

impl fmt::Display for Slot<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Slot::Arg(i) => write!(f, "argument {}", i + 1),
            Slot::NamedArg(i, name) => write!(f, "argument {} (`{name}`)", i + 1),
            Slot::Result => f.write_str("the result"),
            Slot::Output(name) => write!(f, "output `{name}`"),
        }
    }
}

/// How a value of one Arrow type reaches a slot declared with another.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Conversion {
    /// Already the declared type.
    Identity,
    /// A cast every value survives unchanged (`Int32` to `Int64`, `UInt8` to
    /// `Float64`, `Float32` to `Float64`, `Utf8View` to `Utf8`, a NULL column).
    Widen,
    /// A cast that holds only for some values (`Int64` to `Int32`, `Int64` to
    /// `Float64` past 2^53, an integral `Float64` to `Int64`): checked per value.
    Checked,
    /// The `CypherValue` transport (`LargeBinary`): each value is decoded and
    /// converted on its own.
    Decode,
    /// No value of the source type converts to the declared type.
    Refused,
}

/// Whether `t` is one of the string types.
fn is_string_type(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

/// Whether `t` is one of the raw binary types (the `CypherValue` transport,
/// `LargeBinary`, is handled before this is asked).
fn is_binary_type(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView
    )
}

/// Whether `t` is an integer or floating-point type.
fn is_numeric_type(t: &DataType) -> bool {
    t.is_integer() || t.is_floating()
}

/// Bits of precision and signedness of the integer type `t`.
fn exact_bits(t: &DataType) -> Option<(u32, bool)> {
    Some(match t {
        DataType::Int8 => (7, true),
        DataType::Int16 => (15, true),
        DataType::Int32 => (31, true),
        DataType::Int64 => (63, true),
        DataType::UInt8 => (8, false),
        DataType::UInt16 => (16, false),
        DataType::UInt32 => (32, false),
        DataType::UInt64 => (64, false),
        _ => return None,
    })
}

/// The conversion a value of type `actual` takes to the declared type.
#[must_use]
pub fn conversion(declared: &DataType, actual: &DataType) -> Conversion {
    if declared == actual {
        return Conversion::Identity;
    }
    if actual == &DataType::Null {
        return Conversion::Widen;
    }
    if actual == &DataType::LargeBinary {
        return Conversion::Decode;
    }
    if (is_string_type(declared) && is_string_type(actual))
        || (is_binary_type(declared) && is_binary_type(actual))
    {
        return Conversion::Widen;
    }
    if !(is_numeric_type(declared) && is_numeric_type(actual)) {
        return Conversion::Refused;
    }
    let widens = match (exact_bits(actual), exact_bits(declared)) {
        // Integer to integer: every value fits when the target has at least
        // as many value bits and does not drop the sign.
        (Some((from, from_signed)), Some((to, to_signed))) => {
            (from_signed == to_signed && from <= to) || (!from_signed && to_signed && from < to)
        }
        // Integer to float: exact while the integer fits the mantissa.
        (Some((from, _)), None) => match declared {
            DataType::Float64 => from <= 53,
            DataType::Float32 => from <= 24,
            _ => false,
        },
        // Float to float: exact when the target is at least as wide.
        (None, None) => matches!(
            (actual, declared),
            (DataType::Float16, DataType::Float32 | DataType::Float64)
                | (DataType::Float32, DataType::Float64)
        ),
        // Float to integer: only integral values in range.
        (None, Some(_)) => false,
    };
    if widens {
        Conversion::Widen
    } else {
        Conversion::Checked
    }
}

/// The declared [`ArgType`] of positional argument `i`, unwrapping a trailing
/// `Variadic(..)` so arguments past the fixed prefix take its element type.
#[must_use]
pub fn declared_arg_type(args: &[ArgType], i: usize) -> Option<&ArgType> {
    let raw = match args.get(i) {
        Some(a) => Some(a),
        // Past the fixed args: only a trailing variadic keeps matching.
        None => match args.last() {
            Some(v @ ArgType::Variadic(_)) => Some(v),
            _ => None,
        },
    };
    match raw {
        Some(ArgType::Variadic(inner)) => Some(inner.as_ref()),
        other => other,
    }
}

/// The message for a type no value of which converts to the declared one.
fn inconvertible_type_message(
    prefix: &str,
    callee: &Callee<'_>,
    slot: Slot<'_>,
    declared: &DataType,
    actual: &dyn fmt::Display,
) -> String {
    if slot.is_result() {
        format!(
            "{prefix}: InvalidReturnType - {callee}: {slot} is declared {declared} but the \
             callee returned {actual}, which does not convert to it; return a value of the \
             declared type or change the declaration"
        )
    } else {
        format!(
            "{prefix}: InvalidArgumentType - {callee}: {slot} declares {declared} but receives \
             {actual}, which does not convert to it; pass a value of the declared type, \
             converting it explicitly where Cypher can (toInteger(), toFloat(), toString(), \
             toBoolean())"
        )
    }
}

/// The engine error a refusal of the plugin-boundary contract is: a
/// `SyntaxError:` (an argument type that never converts, found at planning)
/// is [`uni_common::UniError::Parse`], every `TypeError:` (a value or type
/// refused at run time, argument or result) is [`uni_common::UniError::Type`].
/// Callers carry it as the error's source, so the API reports the variant
/// (`UniError::recover`) rather than re-reading the text.
#[must_use]
pub fn refusal(message: String) -> uni_common::UniError {
    if message.starts_with("SyntaxError:") {
        uni_common::UniError::Parse {
            message,
            position: None,
            line: None,
            column: None,
            context: None,
        }
    } else {
        uni_common::UniError::Type {
            expected: message,
            actual: String::new(),
        }
    }
}

/// [`refusal`] as a DataFusion error carrying it (`DataFusionError::External`).
#[must_use]
pub fn refusal_error(message: String) -> DataFusionError {
    DataFusionError::External(Box::new(refusal(message)))
}

/// The error for a value the declared type cannot represent exactly.
fn unrepresentable_value_error(
    callee: &Callee<'_>,
    slot: Slot<'_>,
    declared: &DataType,
    shown: &str,
    actual: &str,
) -> DataFusionError {
    let message = if slot.is_result() {
        format!(
            "TypeError: InvalidReturnValue - {callee}: {slot} is declared {declared}, but the \
             callee returned {shown} ({actual}), which {declared} cannot represent exactly; \
             return a value of the declared type (convert it with toInteger(), toFloat() or \
             round() in the body) or declare a wider type"
        )
    } else {
        format!(
            "TypeError: InvalidArgumentValue - {callee}: {slot} declares {declared}, but a row \
             carried {shown} ({actual}), which {declared} cannot represent exactly; convert it \
             explicitly (toInteger(), toFloat(), round()) or declare a wider type"
        )
    };
    refusal_error(message)
}

/// Cast `array` to `target`, refusing any value that does not survive the cast
/// unchanged (overflow, a fractional float to an integer, an integer past the
/// float mantissa). `check` is false for a [`Conversion::Widen`], which every
/// value survives by type.
fn cast_exact(
    array: &ArrayRef,
    target: &DataType,
    check: bool,
    callee: &Callee<'_>,
    slot: Slot<'_>,
) -> DFResult<ArrayRef> {
    let opts = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let refuse_row = |row: usize| {
        let shown = ScalarValue::try_from_array(array, row)
            .map_or_else(|_| "a value".to_owned(), |v| v.to_string());
        unrepresentable_value_error(callee, slot, target, &shown, &array.data_type().to_string())
    };
    // The first row whose value fails the round trip, for the error.
    let first_bad_row = || {
        (0..array.len())
            .find(|&row| {
                let one = array.slice(row, 1);
                match cast_with_options(&one, target, &opts)
                    .and_then(|c| cast_with_options(&c, one.data_type(), &opts))
                {
                    Ok(back) => arrow::compute::kernels::cmp::distinct(&one, &back)
                        .map(|d| d.value(0))
                        .unwrap_or(true),
                    Err(_) => true,
                }
            })
            .unwrap_or(0)
    };
    let Ok(converted) = cast_with_options(array, target, &opts) else {
        return Err(refuse_row(first_bad_row()));
    };
    if !check {
        return Ok(converted);
    }
    let Ok(back) = cast_with_options(&converted, array.data_type(), &opts) else {
        return Err(refuse_row(first_bad_row()));
    };
    let differs = arrow::compute::kernels::cmp::distinct(array, &back)?;
    if differs.true_count() > 0 {
        let row = (0..differs.len()).find(|&r| differs.value(r)).unwrap_or(0);
        return Err(refuse_row(row));
    }
    Ok(converted)
}

/// The Arrow scalar a primitive Cypher value travels as: `None` for a value
/// with no single primitive Arrow form (a list, a map, an entity, a temporal).
#[must_use]
pub fn natural_scalar(value: &Value) -> Option<ScalarValue> {
    Some(match value {
        Value::Null => ScalarValue::Null,
        Value::Bool(b) => ScalarValue::Boolean(Some(*b)),
        Value::Int(i) => ScalarValue::Int64(Some(*i)),
        Value::Float(f) => ScalarValue::Float64(Some(*f)),
        Value::String(s) => ScalarValue::Utf8(Some(s.clone())),
        Value::Bytes(b) => ScalarValue::Binary(Some(b.clone())),
        _ => return None,
    })
}

/// The scalar a value travels as to an argument declared `CypherValue`.
///
/// A primitive is its own scalar; any other value is in the encoding of
/// [`uni_common::cypher_value_codec`], which holds every value exactly.
/// [`argument_value`] reads it back.
///
/// # Examples
///
/// ```
/// use datafusion::logical_expr::ColumnarValue;
/// use uni_common::Value;
/// use uni_plugin::convert::{argument_value, dynamic_scalar};
///
/// let list = Value::List(vec![Value::Float(f64::INFINITY), Value::Null]);
/// let argument = ColumnarValue::Scalar(dynamic_scalar(&list));
/// assert_eq!(argument_value(&argument)?, list);
/// # Ok::<(), uni_plugin::FnError>(())
/// ```
#[must_use]
pub fn dynamic_scalar(value: &Value) -> ScalarValue {
    natural_scalar(value).unwrap_or_else(|| {
        ScalarValue::LargeBinary(Some(uni_common::cypher_value_codec::encode(value)))
    })
}

/// The value a callee was passed as `argument`.
///
/// The inverse of [`dynamic_scalar`], and of every scalar a declared argument
/// arrives as.
///
/// # Errors
///
/// [`FnError::CODE_TYPE_COERCION`] for bytes that do not decode, a number no
/// value holds, and a column of several rows, which is no single value.
pub fn argument_value(argument: &ColumnarValue) -> Result<Value, FnError> {
    let refuse = |what: String| FnError::new(FnError::CODE_TYPE_COERCION, what);
    let array = match argument {
        ColumnarValue::Scalar(ScalarValue::Null) => return Ok(Value::Null),
        ColumnarValue::Scalar(scalar) => scalar
            .to_array()
            .map_err(|e| refuse(format!("an argument could not be read: {e}")))?,
        ColumnarValue::Array(array) if array.len() == 1 => std::sync::Arc::clone(array),
        ColumnarValue::Array(array) => {
            return Err(refuse(format!(
                "an argument of {} rows where one value is expected",
                array.len()
            )));
        }
    };
    array_value(&array, 0)
}

/// The value in `row` of an argument column.
///
/// # Errors
///
/// As [`argument_value`].
pub fn array_value(array: &dyn Array, row: usize) -> Result<Value, FnError> {
    cell_to_value(array, row, CellType::argument()).map_err(|e| {
        let message = format!("an argument of type {}: {e}", array.data_type());
        FnError::new(FnError::CODE_TYPE_COERCION, message).with_cause(e)
    })
}

/// The JSON of an argument for a callee whose contract is JSON.
///
/// # Errors
///
/// As [`argument_value`], and for a NaN or an infinity anywhere in the value:
/// JSON has neither, and the callee would read a null.
pub fn argument_json(argument: &ColumnarValue) -> Result<serde_json::Value, FnError> {
    value_json(argument_value(argument)?)
}

/// The JSON of `value` for a callee whose contract is JSON.
///
/// # Errors
///
/// For a NaN or an infinity anywhere in `value`, which JSON does not have.
pub fn value_json(value: Value) -> Result<serde_json::Value, FnError> {
    if has_no_json(&value) {
        return Err(FnError::new(
            FnError::CODE_TYPE_COERCION,
            "TypeError: InvalidArgumentValue - an argument holds NaN or an infinity, which this \
             procedure cannot take",
        ));
    }
    Ok(serde_json::Value::from(value))
}

/// Whether `value` holds a number JSON cannot write.
fn has_no_json(value: &Value) -> bool {
    match value {
        Value::Float(f) => !f.is_finite(),
        Value::Vector(v) | Value::SparseVector { values: v, .. } => {
            v.iter().any(|f| !f.is_finite())
        }
        Value::List(items) => items.iter().any(has_no_json),
        Value::Map(map) => map.values().any(has_no_json),
        Value::Node(n) => n.properties.values().any(has_no_json),
        Value::Edge(e) => e.properties.values().any(has_no_json),
        Value::Path(p) => {
            let nodes = p.nodes.iter().map(|n| &n.properties);
            let edges = p.edges.iter().map(|e| &e.properties);
            nodes.chain(edges).any(|m| m.values().any(has_no_json))
        }
        _ => false,
    }
}

/// The value in `row` of the output column `field` of a callee.
///
/// A `LargeBinary` output holds encoded values; one of raw bytes is declared
/// `Binary` or marked with [`raw_bytes_field_metadata`]. An `identity` is an
/// id, which keeps its bits.
///
/// # Errors
///
/// For bytes that do not decode and for a type that has no Cypher value.
/// `TypeError: InvalidReturnValue`, naming the callee and the output, for an
/// unsigned number past the range of a Cypher integer: as a float it would
/// lose digits.
///
/// [`raw_bytes_field_metadata`]: uni_common::core::schema::raw_bytes_field_metadata
pub fn output_value(
    array: &dyn Array,
    row: usize,
    field: &arrow_schema::Field,
    identity: bool,
    callee: &Callee<'_>,
    slot: Slot<'_>,
) -> Result<Value, uni_common::UniError> {
    cell_to_value(array, row, CellType::plugin(field, identity)).map_err(|e| match e {
        uni_common::UniError::Storage { message, .. }
            if engine_reads_otherwise(array.data_type()) =>
        {
            refusal(format!(
                "TypeError: InvalidReturnValue - {callee}: {slot} row {row}: {message}"
            ))
        }
        e => e,
    })
}

/// The Arrow type of the engine's column for an output declared `declared`.
///
/// The declared type, unless the engine reads its cells as something a callee
/// does not mean: to the engine a `Binary` is a CRDT and a `UInt64` an id, to
/// a callee they are bytes and a number. An output of such a type, or of a
/// list or struct holding one, is a column of encoded values
/// (`LargeBinary`), which [`engine_column`] builds.
///
/// # Examples
///
/// ```
/// use arrow_schema::DataType;
/// use uni_plugin::convert::engine_type;
///
/// assert_eq!(engine_type(&DataType::Binary), DataType::LargeBinary);
/// assert_eq!(engine_type(&DataType::Int64), DataType::Int64);
/// ```
#[must_use]
pub fn engine_type(declared: &DataType) -> DataType {
    if engine_reads_otherwise(declared) {
        DataType::LargeBinary
    } else {
        declared.clone()
    }
}

/// Whether the engine reads cells of type `t` as something else than
/// [`output_value`] does.
fn engine_reads_otherwise(t: &DataType) -> bool {
    match t {
        DataType::Binary | DataType::BinaryView | DataType::UInt64 => true,
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::FixedSizeList(item, _)
        | DataType::Map(item, _) => engine_reads_otherwise(item.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| engine_reads_otherwise(f.data_type())),
        DataType::Dictionary(_, values) => engine_reads_otherwise(values),
        _ => false,
    }
}

/// The column in which the engine carries the output column `array`, whose
/// type is then its [`engine_type`].
///
/// A column of ids is not one of values and must not be passed here.
///
/// # Errors
///
/// As [`output_value`].
pub fn engine_column(array: &ArrayRef, callee: &Callee<'_>, slot: Slot<'_>) -> DFResult<ArrayRef> {
    if !engine_reads_otherwise(array.data_type()) {
        return Ok(std::sync::Arc::clone(array));
    }
    let field = arrow_schema::Field::new("", array.data_type().clone(), true);
    let encoded = (0..array.len())
        .map(|row| {
            let value = output_value(array.as_ref(), row, &field, false, callee, slot)?;
            Ok((!value.is_null()).then(|| uni_common::cypher_value_codec::encode(&value)))
        })
        .collect::<Result<LargeBinaryArray, uni_common::UniError>>()
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok(std::sync::Arc::new(encoded))
}

/// [`engine_column`] of a columnar result.
fn engine_columnar(col: ColumnarValue, callee: &Callee<'_>) -> DFResult<ColumnarValue> {
    match col {
        ColumnarValue::Array(array) => Ok(ColumnarValue::Array(engine_column(
            &array,
            callee,
            Slot::Result,
        )?)),
        ColumnarValue::Scalar(scalar) if engine_reads_otherwise(&scalar.data_type()) => {
            let one = engine_column(&scalar.to_array()?, callee, Slot::Result)?;
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(&one, 0)?))
        }
        scalar => Ok(scalar),
    }
}

/// Convert the scalar `natural` (a value's own Arrow type) to `target`.
///
/// The form of the contract for adapters that hold one guest value at a time
/// (a loader's result built from a guest-language value).
///
/// # Errors
///
/// As [`value_to_declared`].
pub fn scalar_to_declared(
    natural: ScalarValue,
    target: &DataType,
    callee: &Callee<'_>,
    slot: Slot<'_>,
) -> DFResult<ScalarValue> {
    if natural.is_null() {
        return ScalarValue::try_from(target);
    }
    let natural_type = natural.data_type();
    match conversion(target, &natural_type) {
        Conversion::Identity => Ok(natural),
        Conversion::Widen | Conversion::Checked => {
            let one = natural.to_array_of_size(1)?;
            let cast = cast_exact(&one, target, true, callee, slot)?;
            ScalarValue::try_from_array(&cast, 0)
        }
        Conversion::Decode | Conversion::Refused => Err(refusal_error(inconvertible_type_message(
            "TypeError",
            callee,
            slot,
            target,
            &natural_type,
        ))),
    }
}

/// Convert the Cypher value `value` to a scalar of the declared `target` type.
///
/// This is the value-at-a-time form of the contract, for boundaries that hold
/// Cypher values rather than Arrow columns (procedure arguments, the results
/// of a declared function's body).
///
/// # Errors
///
/// `TypeError: InvalidArgumentValue` / `InvalidReturnValue` for a value the
/// declared type cannot represent exactly; `TypeError: InvalidArgumentType` /
/// `InvalidReturnType` for a value whose type never converts to it.
pub fn value_to_declared(
    value: &Value,
    target: &DataType,
    callee: &Callee<'_>,
    slot: Slot<'_>,
) -> DFResult<ScalarValue> {
    match natural_scalar(value) {
        Some(natural) => scalar_to_declared(natural, target, callee, slot),
        None => Err(refusal_error(inconvertible_type_message(
            "TypeError",
            callee,
            slot,
            target,
            &value_kind(value),
        ))),
    }
}

/// A short name for the kind of a non-primitive value, for error messages.
fn value_kind(value: &Value) -> String {
    let kind = match value {
        Value::List(_) => "a list",
        Value::Map(_) => "a map",
        Value::Node(_) => "a node",
        Value::Edge(_) => "a relationship",
        Value::Path(_) => "a path",
        Value::Vector(_) => "a vector",
        Value::Temporal(_) => "a temporal value",
        _ => "a value",
    };
    format!("{kind} ({value})")
}

/// Decode the `CypherValue` transport column `array` into `target`, value by
/// value.
fn decode_to_declared(
    array: &ArrayRef,
    target: &DataType,
    callee: &Callee<'_>,
    slot: Slot<'_>,
) -> DFResult<ArrayRef> {
    let lb = array
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| DataFusionError::Internal(format!("{callee}: {slot} is not LargeBinary")))?;
    let typed_null = ScalarValue::try_from(target)?;
    let mut out: Vec<ScalarValue> = Vec::with_capacity(lb.len());
    for row in 0..lb.len() {
        if lb.is_null(row) || lb.value(row).is_empty() {
            out.push(typed_null.clone());
            continue;
        }
        let value = uni_common::cypher_value_codec::decode(lb.value(row)).map_err(|e| {
            refusal_error(format!(
                "TypeError: {} - {callee}: {slot} row {row} could not be decoded: {e}",
                if slot.is_result() {
                    "InvalidReturnValue"
                } else {
                    "InvalidArgumentValue"
                }
            ))
        })?;
        out.push(value_to_declared(&value, target, callee, slot)?);
    }
    if out.is_empty() {
        return Ok(arrow::array::new_empty_array(target));
    }
    ScalarValue::iter_to_array(out)
}

/// Convert `array` (of any type) to `target` under the contract.
fn convert_array(
    array: &ArrayRef,
    target: &DataType,
    callee: &Callee<'_>,
    slot: Slot<'_>,
) -> DFResult<ArrayRef> {
    let actual = array.data_type();
    // Under a declared `CypherValue`, bytes are a value like any other; cast,
    // they would be read as the encoding of one.
    if slot.is_result() && target == &DataType::LargeBinary && engine_reads_otherwise(actual) {
        return engine_column(array, callee, slot);
    }
    let conv = conversion(target, actual);
    // A column of NULLs only carries no value to convert: it is a NULL column
    // of the declared type, whatever its own type.
    if conv != Conversion::Identity && array.null_count() == array.len() {
        return Ok(arrow::array::new_null_array(target, array.len()));
    }
    match conv {
        Conversion::Identity => Ok(std::sync::Arc::clone(array)),
        Conversion::Widen => cast_exact(array, target, false, callee, slot),
        Conversion::Checked => cast_exact(array, target, true, callee, slot),
        Conversion::Decode => decode_to_declared(array, target, callee, slot),
        Conversion::Refused => Err(refusal_error(inconvertible_type_message(
            "TypeError",
            callee,
            slot,
            target,
            actual,
        ))),
    }
}

/// Convert one columnar value to `declared` under the contract.
fn convert_columnar(
    col: ColumnarValue,
    declared: Option<&ArgType>,
    rows: usize,
    callee: &Callee<'_>,
    slot: Slot<'_>,
) -> DFResult<ColumnarValue> {
    // Unconverted is not untouched: a callee cannot read a reference into the
    // query's memory (`crate::handles`).
    let Some(ArgType::Primitive(target)) = declared else {
        return crate::handles::materialize_columnar(col);
    };
    if &col.data_type() == target {
        return crate::handles::materialize_columnar(col);
    }
    match col {
        ColumnarValue::Scalar(s) => {
            let one = s.to_array_of_size(1)?;
            let converted = convert_array(&one, target, callee, slot)?;
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &converted, 0,
            )?))
        }
        ColumnarValue::Array(a) => {
            let a = if a.len() == rows {
                a
            } else {
                ColumnarValue::Array(a).to_array(rows)?
            };
            Ok(ColumnarValue::Array(convert_array(
                &a, target, callee, slot,
            )?))
        }
    }
}

/// Convert argument `arg_idx` to the type its declaration names.
///
/// # Errors
///
/// `TypeError: InvalidArgumentValue` for a value the declared type cannot
/// represent exactly; `TypeError: InvalidArgumentType` for an argument whose
/// type never converts.
pub fn convert_arg(
    col: ColumnarValue,
    declared: Option<&ArgType>,
    rows: usize,
    arg_idx: usize,
    callee: &Callee<'_>,
) -> DFResult<ColumnarValue> {
    convert_columnar(col, declared, rows, callee, Slot::Arg(arg_idx))
}

/// Convert every argument in `cols` to the type `declared` names for it.
///
/// # Errors
///
/// As [`convert_arg`], for the first argument that fails.
pub fn convert_args(
    cols: Vec<ColumnarValue>,
    declared: &[ArgType],
    rows: usize,
    callee: &Callee<'_>,
) -> DFResult<Vec<ColumnarValue>> {
    cols.into_iter()
        .enumerate()
        .map(|(i, col)| convert_arg(col, declared_arg_type(declared, i), rows, i, callee))
        .collect()
}

/// Convert every argument column in `arrays` to the type `declared` names for
/// it (the aggregate and window form, which receive arrays).
///
/// # Errors
///
/// As [`convert_arg`], for the first argument that fails.
pub fn convert_arg_arrays(
    arrays: &[ArrayRef],
    declared: &[ArgType],
    callee: &Callee<'_>,
) -> DFResult<Vec<ArrayRef>> {
    arrays
        .iter()
        .enumerate()
        .map(|(i, a)| match declared_arg_type(declared, i) {
            Some(ArgType::Primitive(target)) if a.data_type() != target => {
                convert_array(a, target, callee, Slot::Arg(i))
            }
            _ => Ok(crate::handles::materialize_array(a)?.unwrap_or_else(|| a.clone())),
        })
        .collect()
}

/// Convert a callee's result to its declared result type, in the engine's
/// column for it ([`engine_type`]).
///
/// # Errors
///
/// `TypeError: InvalidReturnValue` for a value the declared type cannot
/// represent exactly; `TypeError: InvalidReturnType` for a result whose type
/// never converts.
pub fn convert_result(
    col: ColumnarValue,
    declared: &ArgType,
    rows: usize,
    callee: &Callee<'_>,
) -> DFResult<ColumnarValue> {
    let converted = convert_columnar(col, Some(declared), rows, callee, Slot::Result)?;
    engine_columnar(converted, callee)
}

/// Convert a callee's single-value result (an aggregate's) to its declared
/// result type, as [`convert_result`] does.
///
/// # Errors
///
/// As [`convert_result`].
pub fn convert_result_scalar(
    value: ScalarValue,
    declared: &ArgType,
    callee: &Callee<'_>,
) -> DFResult<ScalarValue> {
    match convert_result(ColumnarValue::Scalar(value), declared, 1, callee)? {
        ColumnarValue::Scalar(s) => Ok(s),
        ColumnarValue::Array(a) => ScalarValue::try_from_array(&a, 0),
    }
}

/// Convert an output column (a procedure yield, a generator output) named
/// `name` to its declared type `target`.
///
/// The caller passes it on as its [`engine_column`], unless it holds ids.
///
/// # Errors
///
/// As [`convert_result`], naming the output.
pub fn convert_output_array(
    array: &ArrayRef,
    target: &DataType,
    name: &str,
    callee: &Callee<'_>,
) -> DFResult<ArrayRef> {
    convert_array(array, target, callee, Slot::Output(name))
}

/// Refuse, at planning, an argument whose type never converts to the type the
/// callee declares for it.
///
/// # Errors
///
/// `SyntaxError: InvalidArgumentType` naming the callee, the argument and both
/// types.
pub fn check_arg_types(
    callee: &Callee<'_>,
    declared: &[ArgType],
    arg_types: &[DataType],
) -> DFResult<()> {
    for (i, actual) in arg_types.iter().enumerate() {
        if let Some(ArgType::Primitive(target)) = declared_arg_type(declared, i)
            && conversion(target, actual) == Conversion::Refused
        {
            return Err(refusal_error(inconvertible_type_message(
                "SyntaxError",
                callee,
                Slot::Arg(i),
                target,
                actual,
            )));
        }
    }
    Ok(())
}

/// The planning-time message for an argument whose type never converts, for
/// callers that report through another error type.
#[must_use]
pub fn inconvertible_arg_message(
    callee: &Callee<'_>,
    slot: Slot<'_>,
    declared: &DataType,
    actual: &DataType,
) -> String {
    inconvertible_type_message("SyntaxError", callee, slot, declared, actual)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn convert_to(from: &DataType, to: DataType, values: Vec<Option<i64>>) -> DFResult<ArrayRef> {
        let source: ArrayRef = Arc::new(arrow::array::Int64Array::from(values));
        let typed = arrow::compute::cast(&source, from).unwrap();
        let declared = ArgType::Primitive(to);
        match convert_arg(
            ColumnarValue::Array(Arc::clone(&typed)),
            Some(&declared),
            typed.len(),
            0,
            &Callee::function("t.f"),
        )? {
            ColumnarValue::Array(a) => Ok(a),
            ColumnarValue::Scalar(s) => s.to_array(),
        }
    }

    #[test]
    fn every_integer_and_float_width_widens_to_int64_and_float64() {
        for from in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float16,
            DataType::Float32,
            DataType::Float64,
        ] {
            for to in [DataType::Int64, DataType::Float64] {
                let out = convert_to(&from, to.clone(), vec![Some(7), None, Some(0)])
                    .unwrap_or_else(|e| panic!("{from} -> {to}: {e}"));
                assert_eq!(out.data_type(), &to, "{from} -> {to}");
                let back = arrow::compute::cast(&out, &DataType::Int64).unwrap();
                let back = back
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .unwrap();
                assert_eq!(
                    back.iter().collect::<Vec<_>>(),
                    vec![Some(7), None, Some(0)],
                    "{from} -> {to}"
                );
            }
        }
    }

    #[test]
    fn narrowing_is_checked_per_value() {
        let out = convert_to(&DataType::Int64, DataType::Int32, vec![Some(5)]).unwrap();
        assert_eq!(out.data_type(), &DataType::Int32);
        let out = convert_to(&DataType::Int64, DataType::UInt8, vec![Some(255)]).unwrap();
        assert_eq!(out.data_type(), &DataType::UInt8);
        for (from, to, v) in [
            (DataType::Int64, DataType::Int32, 3_000_000_000_i64),
            (DataType::Int64, DataType::UInt8, -1),
            (DataType::Int64, DataType::Float64, (1_i64 << 53) + 1),
            (DataType::Int64, DataType::Float32, (1_i64 << 24) + 1),
        ] {
            let err = convert_to(&from, to.clone(), vec![Some(1), Some(v)])
                .expect_err("an unrepresentable value must be refused")
                .to_string();
            assert!(
                err.contains("TypeError: InvalidArgumentValue") && err.contains(&v.to_string()),
                "{from} -> {to}: {err}"
            );
        }
    }

    #[test]
    fn a_fractional_float_is_refused_where_an_integer_is_declared() {
        let declared = ArgType::Primitive(DataType::Int64);
        let callee = Callee::function("t.f");
        let ok = convert_arg(
            ColumnarValue::Scalar(ScalarValue::Float64(Some(4.0))),
            Some(&declared),
            1,
            0,
            &callee,
        )
        .unwrap();
        assert!(matches!(
            ok,
            ColumnarValue::Scalar(ScalarValue::Int64(Some(4)))
        ));
        for value in [2.5_f64, f64::NAN, 1e300] {
            let err = convert_arg(
                ColumnarValue::Scalar(ScalarValue::Float64(Some(value))),
                Some(&declared),
                1,
                0,
                &callee,
            )
            .expect_err("a value Int64 cannot hold must be refused")
            .to_string();
            assert!(err.contains("InvalidArgumentValue"), "{value}: {err}");
        }
    }

    #[test]
    fn schemaless_values_decode_to_the_declared_type() {
        let encode = |v: &Value| uni_common::cypher_value_codec::encode(v);
        let callee = Callee::function("t.f");
        let lb: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
            Some(encode(&Value::Int(3)).as_slice()),
            None,
            Some(encode(&Value::Float(2.0)).as_slice()),
        ]));
        let declared = ArgType::Primitive(DataType::Int32);
        let out = convert_arg(ColumnarValue::Array(lb), Some(&declared), 3, 0, &callee)
            .unwrap()
            .to_array(3)
            .unwrap();
        let ints = out
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .unwrap();
        assert_eq!(
            ints.iter().collect::<Vec<_>>(),
            vec![Some(3), None, Some(2)]
        );
        for (bad, code) in [
            (Value::Float(2.5), "InvalidArgumentValue"),
            (Value::String("x".into()), "InvalidArgumentType"),
            (Value::List(vec![]), "InvalidArgumentType"),
        ] {
            let arr: ArrayRef =
                Arc::new(LargeBinaryArray::from(vec![Some(encode(&bad).as_slice())]));
            let err = convert_arg(ColumnarValue::Array(arr), Some(&declared), 1, 0, &callee)
                .expect_err("not an Int32")
                .to_string();
            assert!(err.contains(code), "{bad:?}: {err}");
        }
    }

    /// Bytes, unsigned numbers and lists of them become encoded values; a
    /// type both sides read alike is passed on as it is.
    #[test]
    fn the_engine_reads_an_output_as_the_callee_wrote_it() {
        use arrow::array::{BinaryArray, BinaryViewArray, ListArray, UInt64Array};
        use arrow::buffer::OffsetBuffer;
        use arrow_schema::Field;

        let bytes: &[u8] = &[0xff, 0xfe, 0];
        let list = ListArray::new(
            Arc::new(Field::new("item", DataType::Binary, true)),
            OffsetBuffer::from_lengths([1, 0]),
            Arc::new(BinaryArray::from(vec![Some(bytes)])),
            Some(vec![true, false].into()),
        );
        let value = Value::Bytes(bytes.to_vec());
        let cases: Vec<(ArrayRef, Value)> = vec![
            (
                Arc::new(BinaryArray::from(vec![Some(bytes), None])),
                value.clone(),
            ),
            (
                Arc::new(BinaryViewArray::from(vec![Some(bytes), None])),
                value.clone(),
            ),
            (
                Arc::new(UInt64Array::from(vec![Some(i64::MAX as u64), None])),
                Value::Int(i64::MAX),
            ),
            (Arc::new(list), Value::List(vec![value])),
        ];
        let callee = Callee::function("t.f");
        let slot = Slot::Output("o");
        for (array, want) in cases {
            let declared = array.data_type().clone();
            let column = engine_column(&array, &callee, slot).unwrap();
            assert_eq!(column.data_type(), &engine_type(&declared), "{declared}");
            let encoded = column.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
            let got = uni_common::cypher_value_codec::decode(encoded.value(0)).unwrap();
            assert_eq!(got, want, "{declared}");
            assert!(encoded.is_null(1), "{declared}");

            // A scalar result, declared by its type and as any value.
            let scalar = ScalarValue::try_from_array(&array, 0).unwrap();
            for returns in [ArgType::Primitive(declared.clone()), ArgType::CypherValue] {
                let out = convert_result_scalar(scalar.clone(), &returns, &callee).unwrap();
                assert_eq!(
                    out,
                    ScalarValue::LargeBinary(Some(encoded.value(0).to_vec())),
                    "{declared}"
                );
            }
        }
        let ints: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![1]));
        assert!(Arc::ptr_eq(
            &engine_column(&ints, &callee, slot).unwrap(),
            &ints
        ));
    }

    /// An unsigned number no Cypher integer holds is refused, also inside a
    /// list, by an error that names the callee, the output and the number.
    #[test]
    fn an_unsigned_number_out_of_range_is_refused() {
        use arrow::array::{ListArray, UInt64Array};
        use arrow::buffer::OffsetBuffer;

        let callee = Callee::new(CalleeKind::Procedure, "t.p");
        for n in [1u64 << 63, u64::MAX] {
            let numbers: ArrayRef = Arc::new(UInt64Array::from(vec![5, n]));
            let list: ArrayRef = Arc::new(ListArray::new(
                Arc::new(arrow_schema::Field::new("item", DataType::UInt64, true)),
                OffsetBuffer::from_lengths([2]),
                Arc::clone(&numbers),
                None,
            ));
            for array in [numbers, list] {
                let err = engine_column(&array, &callee, Slot::Output("big")).unwrap_err();
                let DataFusionError::External(source) = &err else {
                    panic!("no typed error: {err}");
                };
                assert!(
                    matches!(
                        source.downcast_ref::<uni_common::UniError>(),
                        Some(uni_common::UniError::Type { .. })
                    ),
                    "{err}"
                );
                let shown = err.to_string();
                for part in ["InvalidReturnValue", "t.p", "`big`", &n.to_string()] {
                    assert!(shown.contains(part), "{part}: {shown}");
                }
            }
        }
    }

    #[test]
    fn string_binary_and_null_convert_and_other_types_are_refused() {
        assert_eq!(
            conversion(&DataType::Utf8, &DataType::Utf8View),
            Conversion::Widen
        );
        assert_eq!(
            conversion(&DataType::Utf8, &DataType::LargeUtf8),
            Conversion::Widen
        );
        assert_eq!(
            conversion(&DataType::LargeBinary, &DataType::Binary),
            Conversion::Widen
        );
        assert_eq!(
            conversion(&DataType::Int64, &DataType::Null),
            Conversion::Widen
        );
        for (declared, actual) in [
            (DataType::Int64, DataType::Utf8),
            (DataType::Float64, DataType::Boolean),
            (DataType::Utf8, DataType::Int64),
            (DataType::Boolean, DataType::Int64),
        ] {
            assert_eq!(
                conversion(&declared, &actual),
                Conversion::Refused,
                "{actual} -> {declared}"
            );
            let err = check_arg_types(
                &Callee::function("t.f"),
                &[ArgType::Primitive(declared.clone())],
                std::slice::from_ref(&actual),
            )
            .expect_err("refused at planning")
            .to_string();
            assert!(
                err.contains("SyntaxError: InvalidArgumentType") && err.contains("argument 1"),
                "{err}"
            );
        }
        check_arg_types(
            &Callee::function("t.f"),
            &[ArgType::CypherValue],
            &[DataType::Utf8],
        )
        .unwrap();
    }

    #[test]
    fn results_follow_the_same_rules_and_name_the_result() {
        let callee = Callee::new(CalleeKind::DeclaredFunction, "d.f");
        let int = ArgType::Primitive(DataType::Int64);
        // An integral float result converts exactly.
        let ok = convert_result_scalar(ScalarValue::Float64(Some(3.0)), &int, &callee).unwrap();
        assert_eq!(ok, ScalarValue::Int64(Some(3)));
        // A fractional one is refused, never truncated.
        let err = convert_result_scalar(ScalarValue::Float64(Some(2.5)), &int, &callee)
            .expect_err("2.5 is not an Int64")
            .to_string();
        assert!(
            err.contains("TypeError: InvalidReturnValue") && err.contains("declared function"),
            "{err}"
        );
        // A string result where a number is declared is the wrong type.
        let err = convert_result(
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("x".into()))),
            &int,
            1,
            &callee,
        )
        .expect_err("a string is not an Int64")
        .to_string();
        assert!(err.contains("TypeError: InvalidReturnType"), "{err}");
    }

    #[test]
    fn values_convert_to_the_declared_type_or_are_refused() {
        let callee = Callee::new(CalleeKind::Procedure, "p.echo");
        let slot = Slot::NamedArg(0, "v");
        assert_eq!(
            value_to_declared(&Value::Int(2), &DataType::Float64, &callee, slot).unwrap(),
            ScalarValue::Float64(Some(2.0))
        );
        assert_eq!(
            value_to_declared(&Value::Null, &DataType::Float64, &callee, slot).unwrap(),
            ScalarValue::Float64(None)
        );
        for (bad, code) in [
            (Value::Float(2.5), "TypeError: InvalidArgumentValue"),
            (Value::String("2".into()), "TypeError: InvalidArgumentType"),
            (
                Value::List(vec![Value::Int(1)]),
                "TypeError: InvalidArgumentType",
            ),
        ] {
            let err = value_to_declared(&bad, &DataType::Int64, &callee, slot)
                .expect_err("not an Int64")
                .to_string();
            assert!(err.contains(code) && err.contains("`v`"), "{bad:?}: {err}");
        }
    }
}
