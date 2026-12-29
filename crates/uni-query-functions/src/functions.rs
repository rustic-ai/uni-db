// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The built-in functions: one table of names, arguments, results and kernels.
//!
//! Every list of functions comes from `FUNCTIONS`: the planner's check of a
//! call, the compiler's translation, the row evaluators' dispatch, the type a
//! rule or a subquery declares for a column. A function that is not here is an
//! aggregate (`AGGREGATES`), a plugin's or a user's, or unknown.
//!
//! A `Function` is evaluated for one row (`Function::eval`) and for a batch,
//! and `Batch` says how. A function of numbers or texts runs one kernel in
//! both forms. The batch form reads text and numbers only; an argument of any
//! other type goes row by row through `Function::eval`, so that both answer
//! and refuse alike.
//!
//! [`check_arity`] is the one place that says how many arguments a built-in
//! function takes; `uni_plugin::call` refuses a wrong count, as it does for a
//! plugin's. A null argument gives null, unless the kernel says
//! otherwise; the `Row` functions decide for themselves.

// Rust guideline compliant

use std::collections::HashMap;
use std::fmt::Write;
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
use uni_plugin::call::{self, Arity};

use crate::df_udfs::{get_value_from_array, invoke_cypher_udf, numbers_of};
use crate::expr_eval::{
    self, ABS_OVERFLOW, eval_abs, eval_length, eval_reverse, eval_sign, to_datafusion_err,
};
use crate::row_eval::node;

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
    /// `lpad` and `rpad`: a text, a number of characters and what to fill with.
    Pad { at_the_start: bool },
    /// One value of any type to another.
    Value {
        one: fn(&Value) -> Result<Value>,
        /// The Arrow type of the results for arguments of an Arrow type.
        output: fn(&DataType) -> DataType,
        /// `one` of a column of an Arrow type it has a loop for.
        many: fn(&ArrayRef) -> DFResult<Option<ArrayRef>>,
    },
    /// Any arguments to a value, a row at a time.
    Row(Row),
}

/// A function with a kernel of its own for a row.
struct Row {
    /// The fewest and the most arguments.
    arity: (usize, usize),
    /// The function of a row's arguments, given its first name.
    eval: fn(&str, &[&Value]) -> Result<Value>,
    batch: Batch,
    returns: Returns,
    clock: Clock,
}

/// How a [`Row`] function is evaluated for a batch.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Batch {
    /// By the function of [`crate::df_udfs`] registered under this name.
    Udf(&'static str),
    /// As [`Batch::Udf`] under its first name, or once while planning if every
    /// argument is a constant.
    Temporal,
    /// By an expression the translator builds from what it knows of the
    /// arguments ([`crate::df_expr`]).
    Planner,
}

/// The type of a [`Row`] function's results.
#[derive(Clone, Copy)]
enum Returns {
    Bool,
    Int,
    Float,
    Text,
    /// A list, in the encoding of any value.
    List,
    /// Known only from the value.
    Any,
}

/// What a function reads beside its arguments.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Clock {
    /// Nothing.
    None,
    /// One instant for a statement.
    Statement,
    /// Another instant at each call.
    Wall,
    /// No clock but a random source.
    Random,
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

/// A [`Kernel::Row`].
macro_rules! row {
    ($name:literal, $names:expr, $arity:expr, $eval:expr, $batch:expr, $returns:ident) => {
        row!($name, $names, $arity, $eval, $batch, $returns, None)
    };
    ($name:literal, $names:expr, $arity:expr, $eval:expr, $batch:expr, $returns:ident, $clock:ident) => {
        Function {
            name: $name,
            names: $names,
            kernel: Kernel::Row(Row {
                arity: $arity,
                eval: $eval,
                batch: $batch,
                returns: Returns::$returns,
                clock: Clock::$clock,
            }),
        }
    };
}

/// The current date or time, or the one its argument gives.
macro_rules! clock {
    ($name:literal, $names:expr, $clock:ident) => {
        row!(
            $name,
            $names,
            (0, 1),
            temporal,
            Batch::Temporal,
            Any,
            $clock
        )
    };
}

/// A function of times that reads no clock.
macro_rules! temporal {
    ($name:literal, $names:expr, $arity:expr, $returns:ident) => {
        row!($name, $names, $arity, temporal, Batch::Temporal, $returns)
    };
}

/// An accessor or a relation of intervals.
macro_rules! interval {
    ($name:literal, $dotted:literal, $args:literal, $returns:ident) => {
        row!(
            $name,
            &[$name, $dotted],
            ($args, $args),
            interval,
            Batch::Udf($name),
            $returns
        )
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
    // Null handling.
    row!(
        "coalesce",
        &["coalesce"],
        (1, usize::MAX),
        |_, args| Ok(first_known(args)),
        Batch::Planner,
        Any
    ),
    row!(
        "nullIf",
        &["nullif"],
        (2, 2),
        |_, args| Ok(null_if(args[0], args[1])),
        Batch::Planner,
        Any
    ),
    // Nodes, relationships and paths.
    row!("id", &["id"], (1, 1), entity, Batch::Planner, Int),
    row!(
        "elementId",
        &["elementid"],
        (1, 1),
        entity,
        Batch::Planner,
        Text
    ),
    row!("type", &["type"], (1, 1), entity, Batch::Planner, Text),
    row!(
        "labels",
        &["labels"],
        (1, 1),
        entity,
        Batch::Udf("labels"),
        List
    ),
    row!(
        "properties",
        &["properties"],
        (1, 1),
        entity,
        Batch::Udf("properties"),
        Any
    ),
    row!(
        "keys",
        &["keys"],
        (1, 1),
        |_, args| expr_eval::eval_keys(args[0]),
        Batch::Udf("keys"),
        List
    ),
    row!(
        "nodes",
        &["nodes"],
        (1, 1),
        |_, args| expr_eval::eval_nodes(args[0]),
        Batch::Udf("nodes"),
        List
    ),
    row!(
        "relationships",
        &["relationships"],
        (1, 1),
        |_, args| expr_eval::eval_relationships(args[0]),
        Batch::Udf("relationships"),
        List
    ),
    row!(
        "startNode",
        &["startnode"],
        (1, 1),
        needs_the_graph,
        Batch::Planner,
        Any
    ),
    row!(
        "endNode",
        &["endnode"],
        (1, 1),
        needs_the_graph,
        Batch::Planner,
        Any
    ),
    row!(
        "created_at",
        &["created_at"],
        (1, 1),
        needs_the_graph,
        Batch::Planner,
        Any
    ),
    row!(
        "updated_at",
        &["updated_at"],
        (1, 1),
        needs_the_graph,
        Batch::Planner,
        Any
    ),
    row!(
        "hasLabel",
        &["haslabel"],
        (2, 2),
        |_, args| has_label(args[0], args[1]),
        Batch::Planner,
        Bool
    ),
    row!(
        "uni.temporal.validAt",
        &["uni.temporal.validat", "uni.validat", "validat"],
        (4, 4),
        |_, args| expr_eval::eval_valid_at(args),
        Batch::Planner,
        Bool
    ),
    // Lists. p. 172: `size` is of a list or a text.
    row!(
        "size",
        &["size"],
        (1, 1),
        |_, args| expr_eval::eval_size(args[0]),
        Batch::Udf("_cypher_size"),
        Int
    ),
    row!(
        "head",
        &["head"],
        (1, 1),
        |_, args| expr_eval::eval_head(args[0]),
        Batch::Udf("head"),
        Any
    ),
    row!(
        "last",
        &["last"],
        (1, 1),
        |_, args| expr_eval::eval_last(args[0]),
        Batch::Udf("last"),
        Any
    ),
    row!(
        "tail",
        &["tail"],
        (1, 1),
        |_, args| expr_eval::eval_tail(args[0]),
        Batch::Udf("_cypher_tail"),
        List
    ),
    row!(
        "range",
        &["range"],
        (2, 3),
        |_, args| expr_eval::eval_range_function(args),
        Batch::Udf("range"),
        List
    ),
    // Conversions.
    row!(
        "toInteger",
        &["tointeger", "toint"],
        (1, 1),
        |_, args| expr_eval::eval_tointeger(args[0]),
        Batch::Udf("toInteger"),
        Int
    ),
    row!(
        "toFloat",
        &["tofloat"],
        (1, 1),
        |_, args| expr_eval::eval_tofloat(args[0]),
        Batch::Udf("toFloat"),
        Float
    ),
    row!(
        "toString",
        &["tostring"],
        (1, 1),
        |_, args| expr_eval::eval_tostring(args[0]),
        Batch::Udf("tostring"),
        Text
    ),
    row!(
        "toBoolean",
        &["toboolean", "tobool"],
        (1, 1),
        |_, args| expr_eval::eval_toboolean(args[0]),
        Batch::Udf("toBoolean"),
        Bool
    ),
    // Texts. p. 190: a null start or length is an error.
    row!(
        "substring",
        &["substring"],
        (2, 3),
        |_, args| expr_eval::eval_substring(args),
        Batch::Udf("_cypher_substring"),
        Text
    ),
    row!(
        "split",
        &["split"],
        (2, 2),
        |_, args| expr_eval::eval_split(args),
        Batch::Udf("_cypher_split"),
        List
    ),
    function!("lpad", &["lpad"], Kernel::Pad { at_the_start: true }),
    function!(
        "rpad",
        &["rpad"],
        Kernel::Pad {
            at_the_start: false
        }
    ),
    // Numbers.
    row!(
        "pow",
        &["pow", "power"],
        (2, 2),
        |_, args| expr_eval::eval_power(args),
        Batch::Udf("_cypher_pow"),
        Float
    ),
    row!(
        "atan2",
        &["atan2"],
        (2, 2),
        |_, args| expr_eval::eval_atan2(args),
        Batch::Planner,
        Float
    ),
    row!(
        "rand",
        &["rand", "random"],
        (0, 0),
        |_, _| Ok(Value::Float(rand::random())),
        Batch::Planner,
        Float,
        Random
    ),
    row!(
        "e",
        &["e"],
        (0, 0),
        |_, _| Ok(Value::Float(std::f64::consts::E)),
        Batch::Planner,
        Float
    ),
    row!(
        "pi",
        &["pi"],
        (0, 0),
        |_, _| Ok(Value::Float(std::f64::consts::PI)),
        Batch::Planner,
        Float
    ),
    row!(
        "uni.bitwise.or",
        &["uni.bitwise.or", "uni_bitwise_or"],
        (2, 2),
        bitwise,
        Batch::Udf("uni.bitwise.or"),
        Int
    ),
    row!(
        "uni.bitwise.and",
        &["uni.bitwise.and", "uni_bitwise_and"],
        (2, 2),
        bitwise,
        Batch::Udf("uni.bitwise.and"),
        Int
    ),
    row!(
        "uni.bitwise.xor",
        &["uni.bitwise.xor", "uni_bitwise_xor"],
        (2, 2),
        bitwise,
        Batch::Udf("uni.bitwise.xor"),
        Int
    ),
    row!(
        "uni.bitwise.not",
        &["uni.bitwise.not", "uni_bitwise_not"],
        (1, 1),
        bitwise,
        Batch::Udf("uni.bitwise.not"),
        Int
    ),
    row!(
        "uni.bitwise.shiftLeft",
        &["uni.bitwise.shiftleft", "uni_bitwise_shiftleft"],
        (2, 2),
        bitwise,
        Batch::Udf("uni.bitwise.shiftleft"),
        Int
    ),
    row!(
        "uni.bitwise.shiftRight",
        &["uni.bitwise.shiftright", "uni_bitwise_shiftright"],
        (2, 2),
        bitwise,
        Batch::Udf("uni.bitwise.shiftright"),
        Int
    ),
    // Dates and times. A statement has one clock (TCK Temporal10 [12]).
    clock!("date", &["date"], Statement),
    clock!("time", &["time"], Statement),
    clock!("localtime", &["localtime"], Statement),
    clock!("datetime", &["datetime"], Statement),
    clock!("localdatetime", &["localdatetime"], Statement),
    clock!("date.statement", &["date.statement"], Statement),
    clock!("time.statement", &["time.statement"], Statement),
    clock!("localtime.statement", &["localtime.statement"], Statement),
    clock!("datetime.statement", &["datetime.statement"], Statement),
    clock!(
        "localdatetime.statement",
        &["localdatetime.statement"],
        Statement
    ),
    clock!("date.transaction", &["date.transaction"], Statement),
    clock!("time.transaction", &["time.transaction"], Statement),
    clock!(
        "localtime.transaction",
        &["localtime.transaction"],
        Statement
    ),
    clock!("datetime.transaction", &["datetime.transaction"], Statement),
    clock!(
        "localdatetime.transaction",
        &["localdatetime.transaction"],
        Statement
    ),
    clock!("date.realtime", &["date.realtime"], Wall),
    clock!("time.realtime", &["time.realtime"], Wall),
    clock!("localtime.realtime", &["localtime.realtime"], Wall),
    clock!("datetime.realtime", &["datetime.realtime"], Wall),
    clock!("localdatetime.realtime", &["localdatetime.realtime"], Wall),
    temporal!("duration", &["duration"], (1, 1), Any),
    temporal!("year", &["year"], (1, 1), Int),
    temporal!("month", &["month"], (1, 1), Int),
    temporal!("day", &["day"], (1, 1), Int),
    temporal!("hour", &["hour"], (1, 1), Int),
    temporal!("minute", &["minute"], (1, 1), Int),
    temporal!("second", &["second"], (1, 1), Int),
    temporal!("datetime.fromEpoch", &["datetime.fromepoch"], (1, 2), Any),
    temporal!(
        "datetime.fromEpochMillis",
        &["datetime.fromepochmillis"],
        (1, 1),
        Any
    ),
    temporal!("date.truncate", &["date.truncate"], (1, 3), Any),
    temporal!("time.truncate", &["time.truncate"], (1, 3), Any),
    temporal!("localtime.truncate", &["localtime.truncate"], (1, 3), Any),
    temporal!("datetime.truncate", &["datetime.truncate"], (1, 3), Any),
    temporal!(
        "localdatetime.truncate",
        &["localdatetime.truncate"],
        (1, 3),
        Any
    ),
    temporal!("duration.between", &["duration.between"], (2, 2), Any),
    temporal!("duration.inMonths", &["duration.inmonths"], (2, 2), Any),
    temporal!("duration.inDays", &["duration.indays"], (2, 2), Any),
    temporal!("duration.inSeconds", &["duration.inseconds"], (2, 2), Any),
    // Intervals.
    row!("btic", &["btic"], (1, 1), temporal, Batch::Udf("btic"), Any),
    interval!("btic_lo", "btic.lo", 1, Any),
    interval!("btic_hi", "btic.hi", 1, Any),
    interval!("btic_duration", "btic.duration", 1, Int),
    interval!("btic_is_instant", "btic.is_instant", 1, Bool),
    interval!("btic_is_unbounded", "btic.is_unbounded", 1, Bool),
    interval!("btic_is_finite", "btic.is_finite", 1, Bool),
    interval!("btic_granularity", "btic.granularity", 1, Text),
    interval!("btic_lo_granularity", "btic.lo_granularity", 1, Text),
    interval!("btic_hi_granularity", "btic.hi_granularity", 1, Text),
    interval!("btic_certainty", "btic.certainty", 1, Text),
    interval!("btic_lo_certainty", "btic.lo_certainty", 1, Text),
    interval!("btic_hi_certainty", "btic.hi_certainty", 1, Text),
    interval!("btic_contains_point", "btic.contains_point", 2, Bool),
    interval!("btic_overlaps", "btic.overlaps", 2, Bool),
    interval!("btic_contains", "btic.contains", 2, Bool),
    interval!("btic_before", "btic.before", 2, Bool),
    interval!("btic_after", "btic.after", 2, Bool),
    interval!("btic_meets", "btic.meets", 2, Bool),
    interval!("btic_adjacent", "btic.adjacent", 2, Bool),
    interval!("btic_disjoint", "btic.disjoint", 2, Bool),
    interval!("btic_equals", "btic.equals", 2, Bool),
    interval!("btic_starts", "btic.starts", 2, Bool),
    interval!("btic_during", "btic.during", 2, Bool),
    interval!("btic_finishes", "btic.finishes", 2, Bool),
    interval!("btic_intersection", "btic.intersection", 2, Any),
    interval!("btic_span", "btic.span", 2, Any),
    interval!("btic_gap", "btic.gap", 2, Any),
    // Points.
    row!(
        "point",
        &["point"],
        (1, 1),
        spatial,
        Batch::Udf("point"),
        Any
    ),
    row!(
        "distance",
        &["distance"],
        (2, 2),
        spatial,
        Batch::Udf("distance"),
        Float
    ),
    row!(
        "point.withinBBox",
        &["point.withinbbox"],
        (3, 3),
        spatial,
        Batch::Udf("point.withinbbox"),
        Bool
    ),
    // Vectors and conflict-free values.
    row!(
        "vector_distance",
        &["vector_distance"],
        (2, 3),
        |_, args| vector_distance(args),
        Batch::Udf("vector_distance"),
        Float
    ),
    row!(
        "vector_similarity",
        &["vector_similarity"],
        (2, 2),
        |_, args| expr_eval::eval_vector_similarity(args[0], args[1]),
        Batch::Udf("vector_similarity"),
        Float
    ),
    row!(
        "similar_to",
        &["similar_to"],
        (2, 3),
        |_, args| crate::similar_to::eval_similar_to_pure_args(args),
        Batch::Udf("similar_to"),
        Float
    ),
    row!(
        "sparse_similar_to",
        &["sparse_similar_to"],
        (2, 2),
        |_, args| crate::similar_to::eval_sparse_similar_to_pure(args[0], args[1]),
        Batch::Udf("sparse_similar_to"),
        Float
    ),
    row!(
        "crdt_values",
        &["crdt_values"],
        (1, 1),
        |_, args| expr_eval::eval_crdt_values(&owned(args)),
        Batch::Udf("crdt_values"),
        List
    ),
];

/// The aggregates, in lower case, and how many arguments each takes.
///
/// `count(*)` has one argument, the wildcard.
static AGGREGATES: &[(&str, usize)] = &[
    ("count", 1),
    ("sum", 1),
    ("avg", 1),
    ("min", 1),
    ("max", 1),
    ("collect", 1),
    ("stdev", 1),
    ("stddev", 1),
    ("stdevp", 1),
    ("stddevp", 1),
    ("variance", 1),
    ("variancep", 1),
    ("btic_min", 1),
    ("btic_max", 1),
    ("btic_span_agg", 1),
    ("percentiledisc", 2),
    ("percentilecont", 2),
    ("btic_count_at", 2),
];

fn owned(args: &[&Value]) -> Vec<Value> {
    args.iter().map(|&arg| arg.clone()).collect()
}

fn temporal(name: &str, args: &[&Value]) -> Result<Value> {
    crate::datetime::eval_datetime_function(&name.to_ascii_uppercase(), &owned(args))
}

fn spatial(name: &str, args: &[&Value]) -> Result<Value> {
    crate::spatial::eval_spatial_function(&name.to_ascii_uppercase(), &owned(args))
}

fn interval(name: &str, args: &[&Value]) -> Result<Value> {
    expr_eval::eval_btic_function(&name.to_ascii_uppercase(), &owned(args))
}

fn entity(name: &str, args: &[&Value]) -> Result<Value> {
    expr_eval::eval_entity_function(&name.to_ascii_uppercase(), args[0])
}

/// Bits of integers; null of a null.
fn bitwise(name: &str, args: &[&Value]) -> Result<Value> {
    expr_eval::eval_bitwise_function(name, args)
}

/// A function whose answer is in the row or in storage, not in its argument.
///
/// The evaluators that have them answer it before they look here.
fn needs_the_graph(name: &str, args: &[&Value]) -> Result<Value> {
    if args[0].is_null() {
        return Ok(Value::Null);
    }
    bail!("{name}() reads the graph, which an expression in this place cannot")
}

fn first_known(args: &[&Value]) -> Value {
    args.iter()
        .find(|arg| !arg.is_null())
        .map_or(Value::Null, |&arg| arg.clone())
}

/// `a`, or null if `a = b`.
fn null_if(a: &Value, b: &Value) -> Value {
    if uni_common::semantics::equals(a, b) == Some(true) {
        Value::Null
    } else {
        a.clone()
    }
}

fn has_label(entity: &Value, label: &Value) -> Result<Value> {
    let label = label
        .as_str()
        .ok_or_else(|| anyhow!("hasLabel() takes the label as a string"))?;
    // A type known only by its id has no name here.
    Ok(node::has_labels(entity, &[label.to_owned()], |_| None))
}

fn vector_distance(args: &[&Value]) -> Result<Value> {
    let metric = match args.get(2) {
        Some(metric) => metric
            .as_str()
            .ok_or_else(|| anyhow!("vector_distance() takes the metric as a string"))?,
        None => "cosine",
    };
    expr_eval::eval_vector_distance(args[0], args[1], metric)
}

/// `lpad` and `rpad`: `text` cut or filled up to a number of characters.
///
/// The padding is repeated as often as it takes, and asked for before it is
/// made: `lpad('a', 9000000000)` names a size.
fn pad(name: &str, args: &[&Value], at_the_start: bool) -> Result<Value> {
    if args.iter().any(|arg| arg.is_null()) {
        return Ok(Value::Null);
    }
    let not_a_text = || anyhow!("{name}() expects a string");
    let s = args[0].as_str().ok_or_else(not_a_text)?;
    let len = char_count(name, args[1])?;
    let filling = match args.get(2) {
        Some(filling) => filling.as_str().ok_or_else(not_a_text)?,
        None => " ",
    };
    let missing = len.saturating_sub(s.chars().count());
    if missing == 0 || filling.is_empty() {
        return Ok(Value::String(leftmost(s, len).to_owned()));
    }
    let padding = padding(filling, missing, s)?;
    Ok(Value::String(if at_the_start {
        padding.chain(s.chars()).collect()
    } else {
        s.chars().chain(padding).collect()
    }))
}

/// `missing` characters of `filling`, over and over, to go beside `text`.
///
/// # Errors
///
/// `UniError::MemoryLimitExceeded` if the statement has no room for them.
fn padding<'a>(
    filling: &'a str,
    missing: usize,
    text: &str,
) -> Result<impl Iterator<Item = char> + 'a, UniError> {
    let widest = filling.chars().map(char::len_utf8).max().unwrap_or(1);
    statement_limits::reserve(missing.saturating_mul(widest).saturating_add(text.len()))?;
    Ok(filling.chars().cycle().take(missing))
}

/// [`pad`] of a column, to `len` characters with `filling` for every row.
///
/// The padding is made once, and again only for a row that takes more of it.
fn pad_column(
    texts: &StringArray,
    len: usize,
    filling: &str,
    at_the_start: bool,
) -> DFResult<Option<ArrayRef>> {
    let mut size = OutputSize::new();
    let mut out = TextColumn::new(texts.len(), texts.value_data().len());
    let mut made = String::new();
    let mut made_chars = 0;
    for text in texts {
        let Some(text) = text else {
            out.push(None)?;
            continue;
        };
        let missing = len.saturating_sub(text.chars().count());
        if missing > made_chars && !filling.is_empty() {
            made.clear();
            made.extend(padding(filling, missing, text).map_err(to_datafusion_err)?);
            made_chars = missing;
        }
        // Nothing, if nothing is missing or there is nothing to fill with.
        let fill = leftmost(&made, missing);
        let text = leftmost(text, len);
        size.add(fill.len() + text.len())
            .map_err(to_datafusion_err)?;
        if at_the_start {
            out.push_both(fill, text)?;
        } else {
            out.push_both(text, fill)?;
        }
    }
    out.finish()
}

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
            Kernel::Pad { .. } => 2..=3,
            Kernel::Number { .. } | Kernel::Part(_) | Kernel::Rewrite(_) | Kernel::Value { .. } => {
                1..=1
            }
            Kernel::Row(Row { arity, .. }) => arity.0..=arity.1,
        }
    }

    fn row(&self) -> Option<&Row> {
        match &self.kernel {
            Kernel::Row(row) => Some(row),
            _ => None,
        }
    }

    /// Whether [`FunctionUdf`] is its batch form.
    fn is_registered_here(&self) -> bool {
        self.row().is_none()
    }

    /// The Arrow type of a batch of results for arguments of `types`.
    fn output(&self, types: &[DataType]) -> DataType {
        match &self.kernel {
            Kernel::Number { .. } | Kernel::Round => DataType::Float64,
            Kernel::Part(_)
            | Kernel::Rewrite(_)
            | Kernel::Count(_)
            | Kernel::Replace
            | Kernel::Pad { .. } => DataType::Utf8,
            Kernel::Value { output, .. } => output(types.first().unwrap_or(&DataType::Null)),
            Kernel::Row(row) => match row.returns {
                Returns::Bool => DataType::Boolean,
                Returns::Int => DataType::Int64,
                Returns::Float => DataType::Float64,
                Returns::Text => DataType::Utf8,
                Returns::List | Returns::Any => DataType::LargeBinary,
            },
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
            (Kernel::Pad { at_the_start }, args) => pad(name, args, *at_the_start)?,
            (Kernel::Value { one, .. }, [v]) => one(v)?,
            (Kernel::Row(row), args) => (row.eval)(self.names[0], args)?,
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
        // Null and wrong arguments are for `eval`.
        let constant = |v: &ColumnarValue| match v {
            ColumnarValue::Scalar(v) => v.try_as_str().flatten().map(str::to_owned),
            ColumnarValue::Array(_) => None,
        };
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
            (
                Kernel::Pad { at_the_start },
                [
                    s,
                    ColumnarValue::Scalar(ScalarValue::Int64(Some(len))),
                    filling @ ..,
                ],
            ) => {
                let filling = match filling {
                    [] => Some(" ".to_owned()),
                    [filling, ..] => constant(filling),
                };
                let (Ok(len), Some(filling)) = (usize::try_from(*len), filling) else {
                    return Ok(None);
                };
                map_column(s, |s| match texts(s, field(0))? {
                    Some(s) => pad_column(&s, len, &filling, *at_the_start),
                    None => Ok(None),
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
        self.check_room(text.map_or(0, str::len))?;
        self.0.append_option(text);
        Ok(())
    }

    /// Pushes one text, `head` followed by `tail`.
    fn push_both(&mut self, head: &str, tail: &str) -> DFResult<()> {
        self.check_room(head.len() + tail.len())?;
        self.0.write_str(head)?;
        self.0.append_value(tail);
        Ok(())
    }

    /// Fails if `more` bytes do not fit.
    fn check_room(&self, more: usize) -> DFResult<()> {
        if self.0.values_slice().len() + more > i32::MAX as usize {
            return Err(DataFusionError::Execution(
                "a batch of texts is larger than 2 GiB".into(),
            ));
        }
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
            // No function here takes more than three arguments.
            match row {
                [a] => self.function.eval(&[a]),
                [a, b] => self.function.eval(&[a, b]),
                [a, b, c] => self.function.eval(&[a, b, c]),
                _ => self.function.eval(&row.iter().collect::<Vec<_>>()),
            }
            .map_err(to_datafusion_err)
        })
    }
}

static BATCHED: LazyLock<HashMap<&'static str, (&'static Function, Arc<ScalarUDF>)>> =
    LazyLock::new(|| {
        FUNCTIONS
            .iter()
            .filter(|f| f.is_registered_here())
            .flat_map(|f| f.names.iter().map(move |name| (*name, f)))
            .map(|(name, f)| {
                let udf = ScalarUDF::new_from_impl(FunctionUdf::new(f, name));
                (name, (f, Arc::new(udf)))
            })
            .collect()
    });

static BY_NAME: LazyLock<HashMap<&'static str, &'static Function>> = LazyLock::new(|| {
    FUNCTIONS
        .iter()
        .flat_map(|f| f.names.iter().map(move |name| (*name, f)))
        .collect()
});

/// The function called `name`, in any case.
pub(crate) fn find(name: &str) -> Option<&'static Function> {
    if let Some(function) = BY_NAME.get(name) {
        return Some(*function);
    }
    BY_NAME.get(name.to_ascii_lowercase().as_str()).copied()
}

/// The batch forms this module makes, under every name.
pub(crate) fn udfs() -> impl Iterator<Item = Arc<ScalarUDF>> {
    BATCHED.values().map(|(_, udf)| Arc::clone(udf))
}

/// The names under which the functions of times are registered.
pub(crate) fn temporal_udf_names() -> impl Iterator<Item = &'static str> {
    FUNCTIONS
        .iter()
        .filter(|f| f.row().is_some_and(|row| row.batch == Batch::Temporal))
        .map(|f| f.names[0])
        .chain(["btic"])
}

/// The functions of intervals: name, number of arguments and type.
pub(crate) fn interval_udfs() -> impl Iterator<Item = (&'static str, usize, DataType)> {
    FUNCTIONS
        .iter()
        .filter(|f| f.names[0].starts_with("btic_"))
        .map(|f| (f.names[0], *f.arity().start(), f.output(&[])))
}

/// How a call is compiled.
pub(crate) enum Compiled {
    /// This is the call.
    Call(DfExpr),
    /// A call of the function registered under this name.
    Udf(&'static str),
    /// As [`Compiled::Udf`], or a constant.
    Temporal(&'static str),
    /// The translator builds a call of the function of this first name.
    Planner(&'static str),
}

/// The batch form of a call of the function called `name`, if it is built in.
pub(crate) fn compile(name: &str, args: &[DfExpr]) -> Option<Compiled> {
    let function = find(name)?;
    Some(match function.row().map(|row| row.batch) {
        None => {
            let (_, udf) = &BATCHED[function.names[0]];
            Compiled::Call(DfExpr::ScalarFunction(expr::ScalarFunction::new_udf(
                Arc::clone(udf),
                args.to_vec(),
            )))
        }
        Some(Batch::Udf(name)) => Compiled::Udf(name),
        Some(Batch::Temporal) => Compiled::Temporal(function.names[0]),
        Some(Batch::Planner) => Compiled::Planner(function.names[0]),
    })
}

/// Whether `name`, in any case, is a built-in function that is no aggregate.
///
/// # Examples
///
/// ```
/// use uni_query_functions::functions::{is_aggregate, is_function};
///
/// assert!(is_function("toUpper") && !is_aggregate("toUpper"));
/// assert!(!is_function("count") && is_aggregate("count"));
/// ```
#[must_use]
pub fn is_function(name: &str) -> bool {
    find(name).is_some()
}

/// Whether `name`, in any case, is a built-in aggregate.
#[must_use]
pub fn is_aggregate(name: &str) -> bool {
    aggregate_arity(name).is_some()
}

fn aggregate_arity(name: &str) -> Option<usize> {
    AGGREGATES
        .iter()
        .find(|(aggregate, _)| aggregate.eq_ignore_ascii_case(name))
        .map(|(_, arity)| *arity)
}

/// The Arrow type of the results of the built-in function `name`.
///
/// `LargeBinary`, a value of any type, where it depends on the arguments;
/// `None` for a name that is no built-in function.
#[must_use]
pub fn result_type(name: &str) -> Option<DataType> {
    find(name).map(|function| function.output(&[DataType::LargeBinary]))
}

/// Whether the function or aggregate `name` returns a list, or may (`reverse`).
#[must_use]
pub fn may_return_list(name: &str) -> bool {
    match find(name) {
        Some(function) => {
            function.names[0] == "reverse"
                || function
                    .row()
                    .is_some_and(|row| matches!(row.returns, Returns::List))
        }
        None => name.eq_ignore_ascii_case("collect"),
    }
}

/// Whether every result of the built-in function `name` is a duration or null.
#[must_use]
pub fn returns_duration(name: &str) -> bool {
    find(name).is_some_and(|function| {
        let name = function.names[0];
        name == "duration" || name.starts_with("duration.")
    })
}

/// Whether the function `name` reads the statement's clock, and so has one
/// value for a statement when its arguments do.
#[must_use]
pub fn reads_statement_clock(name: &str) -> bool {
    reads(name, Clock::Statement)
}

/// Whether the function `name` has another value at each call of a statement.
pub(crate) fn reads_wall_clock(name: &str) -> bool {
    reads(name, Clock::Wall)
}

/// Whether the function `name` draws a random number at each call.
#[must_use]
pub fn is_random(name: &str) -> bool {
    reads(name, Clock::Random)
}

/// Whether no call of the built-in `name` differs from another of a statement
/// with equal arguments.
///
/// This is the one answer to the question: a plan or a fact that is kept must
/// not hold the value of a function for which it is false. It is true for a
/// name that is not built in; whether a plugin's function varies is the
/// plugin's to say.
///
/// # Examples
///
/// ```
/// use uni_query_functions::functions::is_repeatable;
///
/// assert!(is_repeatable("datetime") && is_repeatable("abs"));
/// assert!(!is_repeatable("rand") && !is_repeatable("datetime.realtime"));
/// ```
#[must_use]
pub fn is_repeatable(name: &str) -> bool {
    !is_random(name) && !reads_wall_clock(name)
}

/// Whether `name` is a function whose argument is a node or a relationship.
pub(crate) fn is_of_an_element(name: &str) -> bool {
    matches!(
        find(name).map(|function| function.names[0]),
        Some("id" | "elementid" | "type" | "labels" | "properties" | "startnode" | "endnode")
    )
}

/// The names of each built-in function that is no aggregate, for tests that
/// must miss none.
#[doc(hidden)]
pub fn names() -> impl Iterator<Item = &'static [&'static str]> {
    FUNCTIONS.iter().map(|function| function.names)
}

fn reads(name: &str, clock: Clock) -> bool {
    find(name)
        .and_then(Function::row)
        .is_some_and(|row| row.clock == clock)
}

/// How many arguments the built-in function or aggregate `name` takes; `None`
/// for a name that is neither.
fn arity(name: &str) -> Option<RangeInclusive<usize>> {
    find(name)
        .map(Function::arity)
        .or_else(|| aggregate_arity(name).map(|n| n..=n))
}

/// A call of `name` as its arity allows it: `substring(a, b[, c])`.
fn signature(name: &str, arity: Arity) -> String {
    let argument = |i: usize| char::from(b'a' + (i % 26) as u8).to_string();
    let required: Vec<_> = (0..arity.least).map(argument).collect();
    let mut signature = format!("{name}({}", required.join(", "));
    match arity.most {
        None => signature += if arity.least == 0 { "..." } else { ", ..." },
        Some(most) => {
            for i in arity.least..most {
                let comma = if i == 0 { "" } else { ", " };
                signature += &format!("[{comma}{}]", argument(i));
            }
        }
    }
    signature + ")"
}

fn check_count(name: &str, count: usize, arity: &RangeInclusive<usize>) -> Result<()> {
    if arity.contains(&count) {
        return Ok(());
    }
    let arity = Arity {
        least: *arity.start(),
        most: (*arity.end() != usize::MAX).then_some(*arity.end()),
    };
    let callee = format!("function `{name}`");
    call::check_count(&callee, arity, || signature(name, arity), count)?;
    Ok(())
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
        let (_, udf) = &BATCHED[name];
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
        for (&name, (function, _)) in BATCHED.iter() {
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
                Kernel::Value { .. } | Kernel::Row(_) => continue,
                _ => {
                    assert!(
                        ["left", "right", "replace", "lpad", "rpad"].contains(&name),
                        "{name}"
                    );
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
        for (&name, (function, _)) in BATCHED.iter() {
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

    /// A batch of `lpad` and `rpad` answers what `eval` answers for the row,
    /// whatever is missing, and in either form of the column.
    #[test]
    fn a_batch_is_filled_as_its_rows_are() {
        let texts = ["abcdef", "\u{e9}bc", "", "a", "\u{2003}\u{1f600}a", "ab"];
        let rows: Vec<Value> = texts
            .iter()
            .map(|&s| Value::String(s.into()))
            .chain([Value::Null])
            .collect();
        let native: ArrayRef = Arc::new(StringArray::from_iter(
            texts.iter().map(|&s| Some(s)).chain([None]),
        ));
        let encoded: ArrayRef = Arc::new(LargeBinaryArray::from_iter(
            rows.iter().map(|v| (!v.is_null()).then(|| encode(v))),
        ));
        for name in ["lpad", "rpad"] {
            for len in 0..9 {
                for filling in [None, Some(""), Some("x"), Some("xyz"), Some("\u{e9}y")] {
                    let constants: Vec<ScalarValue> = [ScalarValue::Int64(Some(len))]
                        .into_iter()
                        .chain(filling.map(ScalarValue::from))
                        .collect();
                    let args: Vec<Value> = [Value::Int(len)]
                        .into_iter()
                        .chain(filling.map(|s| Value::String(s.into())))
                        .collect();
                    let want: Vec<Value> = rows
                        .iter()
                        .map(|row| {
                            let args: Vec<&Value> = [row].into_iter().chain(&args).collect();
                            find(name).unwrap().eval(&args).unwrap()
                        })
                        .collect();
                    for column in [&native, &encoded] {
                        let got = batch(name, Arc::clone(column), &constants).unwrap();
                        assert_eq!(got, want, "{name} {len} {filling:?}");
                    }
                }
            }
            for refused in [Some(-1), Some(i64::MAX)] {
                let refused = [ScalarValue::Int64(refused)];
                assert!(batch(name, Arc::clone(&native), &refused).is_err());
            }
            let null = [ScalarValue::Int64(None)];
            let made = batch(name, Arc::clone(&native), &null).unwrap();
            assert!(made.iter().all(Value::is_null), "{name}");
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
        for name in ["left", "lpad", "rpad"] {
            assert!(batch(name, mixed(), &[ScalarValue::Int64(Some(1))]).is_err());
        }
    }

    #[test]
    fn an_argument_too_many_or_too_few_is_refused() {
        for (name, takes) in [
            ("abs", 1..=1),
            ("ROUND", 1..=2),
            ("replace", 3..=3),
            ("substring", 2..=3),
            ("count", 1..=1),
            ("percentileDisc", 2..=2),
            ("date", 0..=1),
            ("date.truncate", 1..=3),
            ("btic.lo", 1..=1),
            ("pi", 0..=0),
        ] {
            for count in 0..5 {
                let ok = check_arity(name, count).is_ok();
                assert_eq!(ok, takes.contains(&count), "{name} {count}");
            }
        }
        let err = check_arity("toUpper", 2).unwrap_err().to_string();
        assert!(
            err.contains(
                "SyntaxError: InvalidNumberOfArguments - function `toUpper` takes 1 argument, \
                 got 2; signature: toUpper(a)"
            ),
            "{err}"
        );
        let err = check_arity("substring", 1).unwrap_err().to_string();
        assert!(err.ends_with("signature: substring(a, b[, c])"), "{err}");
    }

    /// The parser's crate cannot read the table, so it has a list of its own.
    #[test]
    fn the_parser_knows_the_aggregates_of_the_table() {
        for (name, _) in AGGREGATES {
            // The aggregates of intervals are resolved as a plugin's are.
            let parsed = uni_cypher::ast::is_builtin_aggregate_name(name);
            assert_eq!(parsed, !name.starts_with("btic_"), "{name}");
        }
        for name in ["percentileCont", "stDevP", "collect", "varianceP"] {
            assert!(is_aggregate(name), "{name}");
        }
    }

    #[test]
    fn a_name_has_one_entry() {
        let mut names: Vec<&str> = FUNCTIONS
            .iter()
            .flat_map(|f| f.names)
            .copied()
            .chain(AGGREGATES.iter().map(|(name, _)| *name))
            .collect();
        for name in &names {
            assert_eq!(*name, name.to_ascii_lowercase());
        }
        let all = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), all);
    }

    /// The table names functions that are registered under that name, and with
    /// the type it says.
    #[test]
    fn every_batch_form_is_registered_with_its_type() {
        let session = datafusion::prelude::SessionContext::new();
        crate::df_udfs::register_cypher_udfs(&session).unwrap();
        let state = session.state();
        let mut checked = 0;
        for function in FUNCTIONS {
            let name = match function.row().map(|row| row.batch) {
                Some(Batch::Udf(name)) => name.to_ascii_lowercase(),
                Some(Batch::Temporal) => function.names[0].to_owned(),
                _ => continue,
            };
            let udf = state
                .scalar_functions()
                .get(&name)
                .unwrap_or_else(|| panic!("{name} is not registered"));
            let types = vec![DataType::LargeBinary; *function.arity().start()];
            let returned = udf.return_type(&types).unwrap();
            let declared = function.output(&types);
            // A list of one type says more than the table does.
            assert!(
                returned == declared || declared == DataType::LargeBinary,
                "{name} returns {returned}, not {declared}"
            );
            checked += 1;
        }
        assert!(checked > 60, "{checked}");
    }

    #[test]
    fn the_library_has_no_function_of_its_own() {
        let session = datafusion::prelude::SessionContext::new();
        crate::df_udfs::register_cypher_udfs(&session).unwrap();
        let state = session.state();
        for name in ["md5", "repeat", "date_trunc", "concat"] {
            assert!(!state.scalar_functions().contains_key(name), "{name}");
        }
        assert!(state.scalar_functions().contains_key("lpad"));
    }

    #[test]
    fn a_text_is_cut_or_filled_to_a_number_of_characters() {
        let call =
            |name: &str, args: &[Value]| find(name).unwrap().eval(&args.iter().collect::<Vec<_>>());
        let text = |s: &str| Value::String(s.to_owned());
        for (name, args, want) in [
            ("lpad", vec![text("5"), Value::Int(3), text("ab")], "ab5"),
            ("rpad", vec![text("5"), Value::Int(4), text("ab")], "5aba"),
            (
                "lpad",
                vec![text("\u{e9}t\u{e9}"), Value::Int(2)],
                "\u{e9}t",
            ),
            ("rpad", vec![text("a"), Value::Int(2)], "a "),
            ("rpad", vec![text("a"), Value::Int(9), text("")], "a"),
        ] {
            assert_eq!(call(name, &args).unwrap(), text(want), "{name} {args:?}");
        }
        assert!(call("lpad", &[text("a"), Value::Null]).unwrap().is_null());
        for count in [Value::Int(-1), Value::Float(2.0), Value::Int(i64::MAX)] {
            assert!(
                call("lpad", &[text("a"), count.clone()]).is_err(),
                "{count:?}"
            );
        }
    }
}
