// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The built-in functions over one number or one text: one kernel each.
//!
//! A [`Function`] is evaluated for one row ([`Function::eval`]) and for a batch
//! ([`udf`]), and the batch runs the same kernel. The batch form reads text and
//! numbers only; an argument of any other type goes row by row through
//! [`Function::eval`], so that both answer and refuse alike.
//!
//! [`check_arity`] is the one place that says how many arguments a built-in
//! function takes.

// Rust guideline compliant

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::ops::RangeInclusive;
use std::sync::{Arc, LazyLock};

use anyhow::{Result, anyhow, bail};
use arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, Int64Array, StringArray, StringBuilder,
};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type};
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::{
    ColumnarValue, Expr as DfExpr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TypeSignature, Volatility, expr,
};
use uni_common::cypher_value_codec::decode_string;
use uni_common::statement_limits::{self, OutputSize};
use uni_common::{UniError, Value};
use uni_cypher::ast::Expr;

use crate::df_udfs::{get_value_from_array, invoke_cypher_udf, numbers_of};
use crate::expr_eval::{
    ABS_OVERFLOW, eval_abs, eval_length, eval_reverse, eval_sign, to_datafusion_err,
};

/// What a function does to its arguments. Null in is null out, unless a kernel
/// says otherwise.
enum Kernel {
    /// A number to a float, or to null outside the function's domain.
    Number {
        one: fn(f64) -> Option<f64>,
        many: fn(&Float64Array) -> Float64Array,
    },
    /// `round(x)` and `round(x, places)`.
    Round,
    /// A text to a part of it.
    Part(fn(&str) -> &str),
    /// A text to another, appended to the buffer.
    Rewrite(fn(&str, &mut String)),
    /// A text and a number of characters to a part of it. A null count is an
    /// error unless the text is null too.
    Count(fn(&str, usize) -> &str),
    /// `replace(original, search, replacement)`.
    Replace,
    /// One value of any type to another.
    Value {
        one: fn(&Value) -> Result<Value>,
        /// The Arrow type of the results for arguments of an Arrow type.
        output: fn(&DataType) -> DataType,
        /// `one` of a column of an Arrow type it has a loop for.
        many: fn(&ArrayRef) -> DFResult<Option<ArrayRef>>,
    },
}

/// A built-in function.
pub(crate) struct Function {
    /// The name errors use.
    name: &'static str,
    /// The names a query may use, in lower case.
    names: &'static [&'static str],
    kernel: Kernel,
}

/// A [`Kernel::Number`] whose value is `$value` where `$domain` holds.
macro_rules! number {
    ($name:literal, $names:expr, $value:expr, $domain:expr) => {
        Function {
            name: $name,
            names: $names,
            kernel: Kernel::Number {
                one: |x| ($domain)(x).then(|| ($value)(x)),
                many: |xs| map_numbers(xs, $value, $domain),
            },
        }
    };
    ($name:literal, $names:expr, $value:expr) => {
        number!($name, $names, $value, |_: f64| true)
    };
}

macro_rules! function {
    ($name:literal, $names:expr, $kernel:expr) => {
        Function {
            name: $name,
            names: $names,
            kernel: $kernel,
        }
    };
}

// The domains. NaN is in every one: it is a number, and the function of it is
// NaN.
fn not_negative(x: f64) -> bool {
    x >= 0.0 || x.is_nan()
}

fn positive(x: f64) -> bool {
    x > 0.0 || x.is_nan()
}

fn within_one(x: f64) -> bool {
    x.abs() <= 1.0 || x.is_nan()
}

// Page numbers are those of the openCypher 9 reference.
static FUNCTIONS: &[Function] = &[
    // p. 175: null for a negative number.
    number!("sqrt", &["sqrt"], f64::sqrt, not_negative),
    // pp. 174-175: null for zero and below. `ln` is an alias.
    number!("log", &["log", "ln"], f64::ln, positive),
    number!("log10", &["log10"], f64::log10, positive),
    // p. 177: null outside [-1, 1].
    number!("asin", &["asin"], f64::asin, within_one),
    number!("acos", &["acos"], f64::acos, within_one),
    number!("exp", &["exp"], f64::exp),
    number!("ceil", &["ceil", "ceiling"], f64::ceil),
    number!("floor", &["floor"], f64::floor),
    number!("sin", &["sin"], f64::sin),
    number!("cos", &["cos"], f64::cos),
    number!("tan", &["tan"], f64::tan),
    number!("atan", &["atan"], f64::atan),
    number!("degrees", &["degrees"], f64::to_degrees),
    number!("radians", &["radians"], f64::to_radians),
    number!("haversin", &["haversin"], |x: f64| (1.0 - x.cos()) / 2.0),
    function!("round", &["round"], Kernel::Round),
    function!(
        "sign",
        &["sign"],
        Kernel::Value {
            one: eval_sign,
            output: |_| DataType::Int64,
            many: signs,
        }
    ),
    // An integer's is an integer, a float's a float.
    function!(
        "abs",
        &["abs"],
        Kernel::Value {
            one: eval_abs,
            output: |t| match t {
                DataType::Int64 | DataType::Float64 => t.clone(),
                _ => DataType::LargeBinary,
            },
            many: magnitudes,
        }
    ),
    // pp. 185, 188, 192: white space of any kind.
    function!("trim", &["trim"], Kernel::Part(str::trim)),
    function!("lTrim", &["ltrim"], Kernel::Part(str::trim_start)),
    function!("rTrim", &["rtrim"], Kernel::Part(str::trim_end)),
    function!("left", &["left"], Kernel::Count(leftmost)),
    function!("right", &["right"], Kernel::Count(rightmost)),
    function!("toUpper", &["toupper", "upper"], Kernel::Rewrite(upper)),
    function!("toLower", &["tolower", "lower"], Kernel::Rewrite(lower)),
    function!("replace", &["replace"], Kernel::Replace),
    // Of a text or a list.
    function!(
        "reverse",
        &["reverse"],
        Kernel::Value {
            one: eval_reverse,
            output: |t| match t {
                DataType::Utf8 => DataType::Utf8,
                _ => DataType::LargeBinary,
            },
            many: reversed,
        }
    ),
    function!(
        "length",
        &["length"],
        Kernel::Value {
            one: eval_length,
            output: |_| DataType::Int64,
            many: lengths,
        }
    ),
];

/// The first `n` characters of `s`.
fn leftmost(s: &str, n: usize) -> &str {
    match s.as_bytes().get(..n) {
        None => s,
        // Each byte is a character.
        Some(head) if head.is_ascii() => &s[..n],
        Some(_) => s.char_indices().nth(n).map_or(s, |(at, _)| &s[..at]),
    }
}

/// The last `n` characters of `s`.
fn rightmost(s: &str, n: usize) -> &str {
    let Some(at) = s.len().checked_sub(n) else {
        return s;
    };
    if s.as_bytes()[at..].is_ascii() {
        return &s[at..];
    }
    // Not all ASCII, so `n` is at least 1.
    s.char_indices()
        .rev()
        .nth(n - 1)
        .map_or(s, |(at, _)| &s[at..])
}

fn upper(s: &str, out: &mut String) {
    let from = out.len();
    if s.is_ascii() {
        out.push_str(s);
        out[from..].make_ascii_uppercase();
    } else {
        out.push_str(&s.to_uppercase());
    }
}

fn lower(s: &str, out: &mut String) {
    let from = out.len();
    if s.is_ascii() {
        out.push_str(s);
        out[from..].make_ascii_lowercase();
    } else {
        out.push_str(&s.to_lowercase());
    }
}

fn signs(column: &ArrayRef) -> DFResult<Option<ArrayRef>> {
    Ok(match column.data_type() {
        DataType::Int64 => {
            let signs: Int64Array = column.as_primitive::<Int64Type>().unary(i64::signum);
            Some(Arc::new(signs))
        }
        DataType::Float64 => {
            // Both zeros and NaN are neither above nor below zero.
            let signs: Int64Array = column
                .as_primitive::<Float64Type>()
                .unary(|x| i64::from(x > 0.0) - i64::from(x < 0.0));
            Some(Arc::new(signs))
        }
        _ => None,
    })
}

fn magnitudes(column: &ArrayRef) -> DFResult<Option<ArrayRef>> {
    Ok(match column.data_type() {
        DataType::Int64 => {
            let magnitudes: Int64Array = column.as_primitive::<Int64Type>().try_unary(|i| {
                i.checked_abs()
                    .ok_or_else(|| DataFusionError::Execution(ABS_OVERFLOW.into()))
            })?;
            Some(Arc::new(magnitudes))
        }
        DataType::Float64 => {
            let magnitudes: Float64Array = column.as_primitive::<Float64Type>().unary(f64::abs);
            Some(Arc::new(magnitudes))
        }
        _ => None,
    })
}

fn reversed(column: &ArrayRef) -> DFResult<Option<ArrayRef>> {
    let Some(texts) = column.as_string_opt::<i32>() else {
        return Ok(None);
    };
    let mut out = TextColumn::new(texts.len(), texts.value_data().len());
    let mut one = String::new();
    for text in texts {
        one.clear();
        out.push(text.map(|text| {
            one.extend(text.chars().rev());
            one.as_str()
        }))?;
    }
    out.finish()
}

fn lengths(column: &ArrayRef) -> DFResult<Option<ArrayRef>> {
    Ok(match column.data_type() {
        DataType::Utf8 => {
            let lengths: Int64Array = column
                .as_string::<i32>()
                .iter()
                .map(|s| s.map(|s| s.chars().count() as i64))
                .collect();
            Some(Arc::new(lengths))
        }
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => {
            let lengths = arrow::compute::kernels::length::length(column)?;
            Some(arrow::compute::cast(&lengths, &DataType::Int64)?)
        }
        _ => None,
    })
}

/// `value` of every number, null where it is outside `domain`.
///
/// The values are computed whatever the domain says, in a loop without a
/// branch; the few batches with a number outside it pay for a second one.
fn map_numbers(
    xs: &Float64Array,
    value: impl Fn(f64) -> f64,
    domain: impl Fn(f64) -> bool,
) -> Float64Array {
    let made: Vec<f64> = xs.values().iter().map(|&x| value(x)).collect();
    let nulls = if xs.values().iter().fold(true, |all, &x| all & domain(x)) {
        xs.nulls().cloned()
    } else {
        let inside = BooleanBuffer::collect_bool(xs.len(), |i| domain(xs.values()[i]));
        NullBuffer::union(xs.nulls(), Some(&NullBuffer::new(inside)))
    };
    Float64Array::new(made.into(), nulls)
}

/// `x` rounded to `places` decimal places, halves away from zero.
fn round_to(x: f64, places: i64) -> f64 {
    let factor = 10f64.powi(i32::try_from(places).unwrap_or(if places < 0 { -400 } else { 400 }));
    let scaled = x * factor;
    // Nothing to round this far to the right.
    if !scaled.is_finite() {
        return x;
    }
    if factor == 0.0 {
        return 0.0;
    }
    scaled.round() / factor
}

/// `original` with every `search` replaced, once the statement has room for it.
fn replace(original: &str, search: &str, replacement: &str) -> Result<String, UniError> {
    let len = original
        .matches(search)
        .count()
        .saturating_mul(replacement.len())
        .saturating_add(original.len());
    statement_limits::reserve(len)?;
    Ok(original.replace(search, replacement))
}

/// The count argument of `left` and `right`.
///
/// Both functions used to read it as `as_i64().unwrap_or(0) as usize`:
/// `left('hello', -1)` answered `'hello'`, and `left('hello', 2.0)` answered
/// `''`.
fn char_count(func: &str, v: &Value) -> Result<usize> {
    let n = v
        .as_i64()
        .ok_or_else(|| anyhow!("{func}() count must be an integer"))?;
    usize::try_from(n).map_err(|_| {
        anyhow!("ArgumentError: NegativeIntegerArgument - {func}() count must be non-negative")
    })
}

impl Function {
    /// How many arguments the function takes.
    fn arity(&self) -> RangeInclusive<usize> {
        match self.kernel {
            Kernel::Round => 1..=2,
            Kernel::Count(_) => 2..=2,
            Kernel::Replace => 3..=3,
            Kernel::Number { .. } | Kernel::Part(_) | Kernel::Rewrite(_) | Kernel::Value { .. } => {
                1..=1
            }
        }
    }

    /// The Arrow type of a batch of results for arguments of `types`.
    fn output(&self, types: &[DataType]) -> DataType {
        match &self.kernel {
            Kernel::Number { .. } | Kernel::Round => DataType::Float64,
            Kernel::Part(_) | Kernel::Rewrite(_) | Kernel::Count(_) | Kernel::Replace => {
                DataType::Utf8
            }
            Kernel::Value { output, .. } => output(types.first().unwrap_or(&DataType::Null)),
        }
    }

    /// The function of one row's arguments.
    ///
    /// # Errors
    ///
    /// For too few or too many arguments, one of the wrong type, and one the
    /// function refuses.
    pub(crate) fn eval(&self, args: &[&Value]) -> Result<Value> {
        let name = self.name;
        check_count(name, args.len(), &self.arity())?;
        let text = |v: &Value| match v {
            Value::String(_) | Value::Null => Ok(()),
            _ => Err(anyhow!("{name}() expects a string")),
        };
        let number = |v: &Value| match v {
            Value::Int(_) | Value::Float(_) => Ok(v.as_f64()),
            Value::Null => Ok(None),
            _ => Err(anyhow!("{name}() expects a number")),
        };
        Ok(match (&self.kernel, args) {
            (Kernel::Number { one, .. }, [x]) => {
                number(x)?.and_then(one).map_or(Value::Null, Value::Float)
            }
            (Kernel::Round, [x]) => number(x)?.map_or(Value::Null, |x| Value::Float(x.round())),
            (Kernel::Round, [x, places]) => match (number(x)?, places) {
                (_, Value::Null) | (None, Value::Int(_)) => Value::Null,
                (Some(x), Value::Int(places)) => Value::Float(round_to(x, *places)),
                _ => bail!("round() takes an integer number of places"),
            },
            (Kernel::Part(part), [Value::String(s)]) => Value::String(part(s).to_owned()),
            (Kernel::Rewrite(rewrite), [Value::String(s)]) => {
                let mut out = String::with_capacity(s.len());
                rewrite(s, &mut out);
                Value::String(out)
            }
            (Kernel::Count(part), [Value::String(s), count]) => {
                Value::String(part(s, char_count(name, count)?).to_owned())
            }
            // p. 186: null if any argument is.
            (Kernel::Replace, _) if args.iter().any(|a| a.is_null()) => Value::Null,
            (Kernel::Replace, [Value::String(s), Value::String(from), Value::String(to)]) => {
                Value::String(replace(s, from, to)?)
            }
            (Kernel::Replace, _) => bail!("replace() expects string arguments"),
            (Kernel::Value { one, .. }, [v]) => one(v)?,
            // A null text, or no text.
            (_, args) => {
                text(args[0])?;
                Value::Null
            }
        })
    }

    /// The function of a batch, if its arguments are of the types it is for.
    fn eval_batch(&self, args: &ScalarFunctionArgs) -> DFResult<Option<ColumnarValue>> {
        let field = |i: usize| args.arg_fields.get(i).map(AsRef::as_ref);
        match (&self.kernel, args.args.as_slice()) {
            (Kernel::Number { many, .. }, [x]) => {
                map_column(x, |x| Ok(Some(Arc::new(many(&numbers(self.name, x)?)))))
            }
            (Kernel::Round, [x]) => map_column(x, |x| {
                let xs = numbers(self.name, x)?;
                Ok(Some(Arc::new(map_numbers(&xs, f64::round, |_| true))))
            }),
            (Kernel::Value { many, .. }, [x]) => map_column(x, many),
            (Kernel::Part(part), [s]) => map_column(s, |s| {
                let Some(s) = texts(s, field(0))? else {
                    return Ok(None);
                };
                let mut out = TextColumn::new(s.len(), s.value_data().len());
                for s in &s {
                    out.push(s.map(part))?;
                }
                out.finish()
            }),
            (Kernel::Rewrite(rewrite), [s]) => map_column(s, |s| {
                let Some(s) = texts(s, field(0))? else {
                    return Ok(None);
                };
                let mut out = TextColumn::new(s.len(), s.value_data().len());
                let mut one = String::new();
                for s in &s {
                    one.clear();
                    out.push(s.map(|s| {
                        rewrite(s, &mut one);
                        one.as_str()
                    }))?;
                }
                out.finish()
            }),
            (Kernel::Count(part), [s, ColumnarValue::Scalar(ScalarValue::Int64(Some(n)))]) => {
                let Ok(n) = usize::try_from(*n) else {
                    return Ok(None);
                };
                map_column(s, |s| {
                    let Some(s) = texts(s, field(0))? else {
                        return Ok(None);
                    };
                    let mut out = TextColumn::new(s.len(), s.value_data().len());
                    for s in &s {
                        out.push(s.map(|s| part(s, n)))?;
                    }
                    out.finish()
                })
            }
            (Kernel::Replace, [s, from, to]) => {
                // Null and wrong arguments are for `eval`.
                let constant = |v: &ColumnarValue| match v {
                    ColumnarValue::Scalar(v) => v.try_as_str().flatten().map(str::to_owned),
                    ColumnarValue::Array(_) => None,
                };
                let (Some(from), Some(to)) = (constant(from), constant(to)) else {
                    return Ok(None);
                };
                map_column(s, |s| {
                    let Some(s) = texts(s, field(0))? else {
                        return Ok(None);
                    };
                    let mut size = OutputSize::new();
                    let mut out = TextColumn::new(s.len(), s.value_data().len());
                    for s in &s {
                        let made = s
                            .map(|s| replace(s, &from, &to))
                            .transpose()
                            .map_err(to_datafusion_err)?;
                        size.add(made.as_ref().map_or(0, String::len))
                            .map_err(to_datafusion_err)?;
                        out.push(made.as_deref())?;
                    }
                    out.finish()
                })
            }
            _ => Ok(None),
        }
    }
}

/// `f` of a column, or of one value for every row. `None` if `f` is not for it.
fn map_column(
    column: &ColumnarValue,
    f: impl Fn(&ArrayRef) -> DFResult<Option<ArrayRef>>,
) -> DFResult<Option<ColumnarValue>> {
    Ok(match column {
        ColumnarValue::Array(values) => f(values)?.map(ColumnarValue::Array),
        ColumnarValue::Scalar(value) => f(&value.to_array_of_size(1)?)?
            .map(|made| ScalarValue::try_from_array(&made, 0))
            .transpose()?
            .map(ColumnarValue::Scalar),
    })
}

/// A column read as numbers. Null stays null; anything else is an error.
fn numbers(name: &str, column: &ArrayRef) -> DFResult<Float64Array> {
    let numbers = numbers_of(column)?;
    numbers
        .as_primitive_opt()
        .cloned()
        .ok_or_else(|| DataFusionError::Internal(format!("{name}() read no floats")))
}

/// A column of texts and nulls; `None` if it holds anything else.
fn texts(column: &ArrayRef, field: Option<&Field>) -> DFResult<Option<StringArray>> {
    Ok(match column.data_type() {
        DataType::Utf8 => Some(column.as_string().clone()),
        DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => Some(
            arrow::compute::cast(column, &DataType::Utf8)?
                .as_string()
                .clone(),
        ),
        DataType::LargeBinary => {
            let values = column.as_binary::<i64>();
            let mut out = TextColumn::new(values.len(), values.value_data().len());
            let raw = field.is_some_and(|f| f.metadata().contains_key("uni_raw_bytes"));
            for (row, value) in values.iter().enumerate() {
                let text = match value {
                    Some(bytes) if !raw => decode_string(bytes).map_err(to_datafusion_err)?,
                    _ => None,
                };
                if text.is_none() && value.is_some() {
                    match get_value_from_array(column, row, field)? {
                        Value::Null => {}
                        // Text in the older JSON form.
                        Value::String(s) if !raw => {
                            out.push(Some(&s))?;
                            continue;
                        }
                        _ => return Ok(None),
                    }
                }
                out.push(text.as_deref())?;
            }
            Some(out.0.finish())
        }
        _ => None,
    })
}

/// Builds a column of texts, whose offsets have 31 bits.
struct TextColumn(StringBuilder);

impl TextColumn {
    fn new(rows: usize, bytes: usize) -> Self {
        Self(StringBuilder::with_capacity(rows, bytes))
    }

    fn push(&mut self, text: Option<&str>) -> DFResult<()> {
        let len = self.0.values_slice().len() + text.map_or(0, str::len);
        if len > i32::MAX as usize {
            return Err(DataFusionError::Execution(
                "a batch of texts is larger than 2 GiB".into(),
            ));
        }
        self.0.append_option(text);
        Ok(())
    }

    fn finish(mut self) -> DFResult<Option<ArrayRef>> {
        Ok(Some(Arc::new(self.0.finish())))
    }
}

/// A [`Function`] under one of its names.
struct FunctionUdf {
    function: &'static Function,
    name: &'static str,
    signature: Signature,
}

impl FunctionUdf {
    fn new(function: &'static Function, name: &'static str) -> Self {
        let signatures = function.arity().map(TypeSignature::Any).collect();
        Self {
            function,
            name,
            signature: Signature::one_of(signatures, Volatility::Immutable),
        }
    }
}

impl std::fmt::Debug for FunctionUdf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("FunctionUdf").field(&self.name).finish()
    }
}

impl PartialEq for FunctionUdf {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for FunctionUdf {}

impl Hash for FunctionUdf {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

impl ScalarUDFImpl for FunctionUdf {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        Ok(self.function.output(arg_types))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        if let Some(made) = self.function.eval_batch(&args)? {
            return Ok(made);
        }
        let output = args.return_field.data_type().clone();
        invoke_cypher_udf(args, &output, |row| {
            self.function
                .eval(&row.iter().collect::<Vec<_>>())
                .map_err(to_datafusion_err)
        })
    }
}

static BY_NAME: LazyLock<HashMap<&'static str, (&'static Function, Arc<ScalarUDF>)>> =
    LazyLock::new(|| {
        FUNCTIONS
            .iter()
            .flat_map(|f| f.names.iter().map(move |name| (*name, f)))
            .map(|(name, f)| {
                let udf = ScalarUDF::new_from_impl(FunctionUdf::new(f, name));
                (name, (f, Arc::new(udf)))
            })
            .collect()
    });

/// The function called `name`, in any case.
pub(crate) fn find(name: &str) -> Option<&'static Function> {
    BY_NAME
        .get(name.to_ascii_lowercase().as_str())
        .map(|(function, _)| *function)
}

/// The batch forms, under every name.
pub(crate) fn udfs() -> impl Iterator<Item = Arc<ScalarUDF>> {
    BY_NAME.values().map(|(_, udf)| Arc::clone(udf))
}

/// A call of the function called `name`, if this module has it.
pub(crate) fn call(name: &str, args: &[DfExpr]) -> Option<DfExpr> {
    let (_, udf) = BY_NAME.get(name.to_ascii_lowercase().as_str())?;
    Some(DfExpr::ScalarFunction(expr::ScalarFunction::new_udf(
        Arc::clone(udf),
        args.to_vec(),
    )))
}

/// How many arguments the built-in function `name` takes; `None` for a name
/// that is no built-in, or that takes any number.
fn arity(name: &str) -> Option<RangeInclusive<usize>> {
    if let Some(function) = find(name) {
        return Some(function.arity());
    }
    Some(match name.to_ascii_uppercase().as_str() {
        "E" | "PI" | "RAND" | "RANDOM" => 0..=0,
        "COUNT" => 0..=1,
        "SUM" | "AVG" | "MIN" | "MAX" | "COLLECT" | "BTIC_MIN" | "BTIC_MAX" | "BTIC_SPAN_AGG"
        | "TOSTRING" | "TOINTEGER" | "TOINT" | "TOFLOAT" | "TOBOOLEAN" | "TOBOOL" | "SIZE"
        | "HEAD" | "LAST" | "TAIL" | "KEYS" | "LABELS" | "TYPE" | "PROPERTIES" | "ID"
        | "ELEMENTID" | "NODES" | "RELATIONSHIPS" | "STARTNODE" | "ENDNODE" => 1..=1,
        "PERCENTILEDISC" | "PERCENTILECONT" | "BTIC_COUNT_AT" | "SPLIT" | "POW" | "POWER"
        | "ATAN2" | "NULLIF" | "HASLABEL" => 2..=2,
        "SUBSTRING" | "RANGE" => 2..=3,
        "COALESCE" => 1..=usize::MAX,
        _ => return None,
    })
}

fn check_count(name: &str, count: usize, arity: &RangeInclusive<usize>) -> Result<()> {
    if arity.contains(&count) {
        return Ok(());
    }
    let (least, most) = (*arity.start(), *arity.end());
    let takes = match most {
        _ if least == most => least.to_string(),
        usize::MAX => format!("at least {least}"),
        _ => format!("{least} or {most}"),
    };
    let noun = if takes == "1" {
        "argument"
    } else {
        "arguments"
    };
    bail!("SyntaxError: InvalidNumberOfArguments - {name}() takes {takes} {noun}, got {count}")
}

/// [`check_arity`] of a call as a plan has it.
///
/// `startNode(r)` and `endNode(r)` inside a subquery get the endpoint of the
/// outer row from the engine, as a parameter after `r`. It is not counted.
///
/// # Errors
///
/// As [`check_arity`].
pub fn check_call(name: &str, args: &[Expr]) -> Result<()> {
    let from_the_engine =
        |arg: &&Expr| matches!(arg, Expr::Parameter(p) if p.starts_with("_endpoint."));
    let ours = args.iter().filter(from_the_engine).count();
    check_arity(name, args.len() - ours)
}

/// Refuses a call of the built-in function `name` with `count` arguments it
/// does not take: an argument is used or refused, never ignored.
///
/// # Errors
///
/// `InvalidNumberOfArguments` for fewer or more. Any count passes for a name
/// this crate does not define.
///
/// # Examples
///
/// ```
/// use uni_query_functions::functions::check_arity;
///
/// assert!(check_arity("toUpper", 1).is_ok());
/// assert!(check_arity("toUpper", 2).is_err());
/// assert!(check_arity("my.function", 7).is_ok());
/// ```
pub fn check_arity(name: &str, count: usize) -> Result<()> {
    arity(name).map_or(Ok(()), |arity| check_count(name, count, &arity))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::LargeBinaryArray;
    use datafusion::config::ConfigOptions;
    use uni_common::cypher_value_codec::encode;

    use super::*;

    /// The batch form of `name` over a column and constants.
    fn batch(name: &str, column: ArrayRef, constants: &[ScalarValue]) -> DFResult<Vec<Value>> {
        let (_, udf) = &BY_NAME[name];
        let number_rows = column.len();
        let args: Vec<_> = std::iter::once(ColumnarValue::Array(column))
            .chain(constants.iter().cloned().map(ColumnarValue::Scalar))
            .collect();
        let arg_fields = args
            .iter()
            .map(|a| Arc::new(Field::new("a", a.data_type(), true)))
            .collect();
        let types: Vec<_> = args.iter().map(ColumnarValue::data_type).collect();
        let output = udf.return_type(&types)?;
        let made = udf.invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows,
            return_field: Arc::new(Field::new("r", output.clone(), true)),
            config_options: Arc::new(ConfigOptions::new()),
        })?;
        let made = made.into_array(number_rows)?;
        assert_eq!(made.data_type(), &output, "{name}");
        (0..number_rows)
            .map(|row| get_value_from_array(&made, row, None))
            .collect()
    }

    /// Every one-argument function of a text or a number, over each carrier of
    /// the argument, answers what `eval` answers for the row.
    #[test]
    fn a_batch_answers_as_its_rows_do() {
        let texts = ["", " a\u{2003}", "\tStra\u{df}e ", "abc", "\u{e9}\u{301}x"];
        let numbers = [
            0.0,
            -0.0,
            0.5,
            -1.0,
            1.5,
            -2.5,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        let mut compared = 0;
        for (&name, (function, _)) in BY_NAME.iter() {
            let (rows, native): (Vec<Value>, ArrayRef) = match function.kernel {
                Kernel::Number { .. } | Kernel::Round => (
                    numbers.iter().map(|&x| Value::Float(x)).collect(),
                    Arc::new(Float64Array::from_iter(
                        numbers.iter().map(|&x| Some(x)).chain([None]),
                    )),
                ),
                Kernel::Part(_) | Kernel::Rewrite(_) => (
                    texts.iter().map(|&s| Value::String(s.into())).collect(),
                    Arc::new(StringArray::from_iter(
                        texts.iter().map(|&s| Some(s)).chain([None]),
                    )),
                ),
                Kernel::Value { .. } => continue,
                _ => {
                    assert!(["left", "right", "replace"].contains(&name), "{name}");
                    continue;
                }
            };
            let want: Vec<Value> = rows
                .iter()
                .chain([&Value::Null])
                .map(|v| function.eval(&[v]).unwrap())
                .collect();
            let encoded =
                LargeBinaryArray::from_iter(rows.iter().map(|v| Some(encode(v))).chain([None]));
            for column in [native, Arc::new(encoded)] {
                let got = batch(name, column, &[]).unwrap();
                assert_eq!(format!("{got:?}"), format!("{want:?}"), "{name}");
                compared += got.len();
            }
        }
        assert!(compared > 300, "{compared}");
    }

    /// So does every function of a value, in each type it has a loop for and in
    /// the encoded form.
    #[test]
    fn a_typed_loop_answers_as_its_rows_do() {
        use arrow::array::ListArray;

        let list = ListArray::from_iter_primitive::<Int64Type, _, _>([
            Some(vec![Some(1), None, Some(3)]),
            None,
            Some(vec![]),
        ]);
        let columns: [ArrayRef; 4] = [
            Arc::new(Int64Array::from(vec![
                Some(-5),
                None,
                Some(0),
                Some(i64::MAX),
            ])),
            Arc::new(Float64Array::from(vec![
                Some(-2.5),
                None,
                Some(-0.0),
                Some(f64::NAN),
            ])),
            Arc::new(StringArray::from(vec![
                Some("a\u{e9}\u{1f600}"),
                None,
                Some(""),
            ])),
            Arc::new(list),
        ];
        let mut loops = 0;
        for (&name, (function, _)) in BY_NAME.iter() {
            let Kernel::Value { many, .. } = function.kernel else {
                continue;
            };
            for column in &columns {
                if many(column).unwrap().is_none() {
                    continue;
                }
                loops += 1;
                let rows: Vec<Value> = (0..column.len())
                    .map(|row| get_value_from_array(column, row, None).unwrap())
                    .collect();
                let want: Vec<Value> = rows.iter().map(|v| function.eval(&[v]).unwrap()).collect();
                let encoded = LargeBinaryArray::from_iter(
                    rows.iter().map(|v| (!v.is_null()).then(|| encode(v))),
                );
                for column in [Arc::clone(column), Arc::new(encoded)] {
                    let got = batch(name, column, &[]).unwrap();
                    assert_eq!(format!("{got:?}"), format!("{want:?}"), "{name}");
                }
            }
        }
        assert_eq!(loops, 7);
        let smallest = Arc::new(Int64Array::from(vec![i64::MIN]));
        assert!(batch("abs", smallest, &[]).is_err());
    }

    #[test]
    fn a_count_of_characters_agrees_with_counting_them() {
        for s in ["", "abc", "\u{e9}bc", "ab\u{e9}", "\u{2003}\u{1f600}a"] {
            for n in 0..6 {
                let head: String = s.chars().take(n).collect();
                let skip = s.chars().count().saturating_sub(n);
                let tail: String = s.chars().skip(skip).collect();
                assert_eq!(leftmost(s, n), head, "{s:?} {n}");
                assert_eq!(rightmost(s, n), tail, "{s:?} {n}");
                let column = Arc::new(StringArray::from(vec![s]));
                let count = [ScalarValue::Int64(Some(n as i64))];
                let got = batch("left", column, &count).unwrap();
                assert_eq!(got, [Value::String(head)], "{s:?} {n}");
            }
        }
    }

    #[test]
    fn a_value_of_another_type_is_refused_in_a_batch_too() {
        let mixed = || {
            Arc::new(LargeBinaryArray::from_iter_values([
                encode(&Value::String("a".into())),
                encode(&Value::Int(5)),
            ])) as ArrayRef
        };
        for name in ["trim", "toupper", "sqrt", "log"] {
            assert!(batch(name, mixed(), &[]).is_err(), "{name}");
        }
        assert!(batch("left", mixed(), &[ScalarValue::Int64(Some(1))]).is_err());
    }

    #[test]
    fn an_argument_too_many_or_too_few_is_refused() {
        for (name, takes) in [
            ("abs", 1..=1),
            ("ROUND", 1..=2),
            ("replace", 3..=3),
            ("substring", 2..=3),
            ("count", 0..=1),
            ("pi", 0..=0),
        ] {
            for count in 0..5 {
                let ok = check_arity(name, count).is_ok();
                assert_eq!(ok, takes.contains(&count), "{name} {count}");
            }
        }
        let err = check_arity("toUpper", 2).unwrap_err().to_string();
        assert_eq!(
            err,
            "SyntaxError: InvalidNumberOfArguments - toUpper() takes 1 argument, got 2"
        );
    }
}
