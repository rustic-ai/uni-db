// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The call contract at every plugin boundary: how many arguments a call has,
//! and what a `NULL` among them does.
//!
//! [`crate::convert`] decides what each value becomes; this module decides
//! whether the call takes place at all. Both rules come from the signature the
//! plugin declares, and are the same for every loader:
//!
//! - **Count.** A call with fewer arguments than the declaration needs, or
//!   more than it takes, is refused while the statement is planned, by a
//!   `SyntaxError: InvalidNumberOfArguments` that shows the signature
//!   ([`check_count`]). A trailing `Variadic` takes zero or more arguments; an
//!   omitted argument of a procedure takes its declared default
//!   ([`omitted_arguments`]).
//! - **NULL.** Under [`NullHandling::PropagateNulls`] the callee never sees a
//!   `NULL` argument: a function answers `NULL` for that row
//!   ([`invoke_scalar`]), an aggregate skips the row ([`skip_null_rows`]), a
//!   procedure yields no rows ([`any_null`]). Under
//!   [`NullHandling::UserHandled`] every `NULL` is passed on.

use std::borrow::Cow;
use std::fmt;

use arrow::array::{Array, ArrayRef, BooleanArray, LargeBinaryArray, UInt32Array};
use arrow::buffer::{BooleanBuffer, NullBuffer};
use arrow_schema::DataType;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::ColumnarValue;
use datafusion::scalar::ScalarValue;

use crate::adapter_common::arrow_types::argtype_to_arrow;
use crate::convert::{Callee, declared_arg_type, refusal};
use crate::errors::FnError;
use crate::traits::procedure::NamedArgType;
use crate::traits::scalar::{ArgType, FnSignature, NullHandling, ScalarPluginFn};

// Rust guideline compliant

/// How many arguments a callable takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Arity {
    /// The fewest arguments a call may have.
    pub least: usize,
    /// The most arguments a call may have; `None` for no limit.
    pub most: Option<usize>,
}

impl Arity {
    /// The arity of a function or aggregate declared with `args`.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_plugin::call::Arity;
    /// use uni_plugin::traits::scalar::ArgType;
    ///
    /// let rest = ArgType::Variadic(Box::new(ArgType::CypherValue));
    /// let arity = Arity::of_types(&[ArgType::CypherValue, rest]);
    /// assert!(!arity.admits(0) && arity.admits(1) && arity.admits(9));
    /// ```
    #[must_use]
    pub fn of_types(args: &[ArgType]) -> Self {
        match args.last() {
            Some(ArgType::Variadic(_)) => Self {
                least: args.len() - 1,
                most: None,
            },
            _ => Self {
                least: args.len(),
                most: Some(args.len()),
            },
        }
    }

    /// The arity of a procedure declared with `args`.
    ///
    /// An argument may be omitted when it and all after it have a default.
    #[must_use]
    pub fn of_named(args: &[NamedArgType]) -> Self {
        let variadic = args
            .last()
            .is_some_and(|a| matches!(a.ty, ArgType::Variadic(_)));
        let fixed = &args[..args.len() - usize::from(variadic)];
        Self {
            least: fixed
                .iter()
                .rposition(|a| a.default.is_none())
                .map_or(0, |last| last + 1),
            most: (!variadic).then_some(args.len()),
        }
    }

    /// Whether a call with `count` arguments is one the callable takes.
    #[must_use]
    pub fn admits(&self, count: usize) -> bool {
        count >= self.least && self.most.is_none_or(|most| count <= most)
    }
}

impl fmt::Display for Arity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let noun = |n: usize| if n == 1 { "argument" } else { "arguments" };
        match (self.least, self.most) {
            (0, Some(0)) => f.write_str("no arguments"),
            (least, Some(most)) if least == most => write!(f, "{most} {}", noun(most)),
            (least, Some(most)) if least + 1 == most => write!(f, "{least} or {most} arguments"),
            (least, Some(most)) => write!(f, "{least} to {most} arguments"),
            (least, None) => write!(f, "at least {least} {}", noun(least)),
        }
    }
}

/// Refuses a call of `callee` with `given` arguments that `arity` excludes.
///
/// `signature` writes the declaration for the message and runs only for a
/// refused call. Every kind of callable goes through this, so that a wrong
/// count reads alike whoever defines the callable.
///
/// # Errors
///
/// [`uni_common::UniError::Parse`], `SyntaxError: InvalidNumberOfArguments`.
///
/// # Examples
///
/// ```
/// use uni_plugin::call::{Arity, check_count};
///
/// let two = Arity { least: 2, most: Some(2) };
/// assert!(check_count(&"function `f`", two, || "f(a, b)".into(), 2).is_ok());
/// let err = check_count(&"function `f`", two, || "f(a, b)".into(), 1).unwrap_err();
/// assert!(err.to_string().contains("takes 2 arguments, got 1; signature: f(a, b)"));
/// ```
pub fn check_count(
    callee: &dyn fmt::Display,
    arity: Arity,
    signature: impl FnOnce() -> String,
    given: usize,
) -> Result<(), uni_common::UniError> {
    if arity.admits(given) {
        return Ok(());
    }
    Err(refusal(format!(
        "SyntaxError: InvalidNumberOfArguments - {callee} takes {arity}, got {given}; signature: {}",
        signature()
    )))
}

/// [`check_count`] for a callable declared by its argument types.
///
/// # Errors
///
/// As [`check_count`].
pub fn check_type_count(
    callee: &Callee<'_>,
    args: &[ArgType],
    given: usize,
) -> Result<(), uni_common::UniError> {
    let signature = || {
        let shown: Vec<String> = args.iter().map(type_name).collect();
        format!("{}({})", callee.name, shown.join(", "))
    };
    check_count(callee, Arity::of_types(args), signature, given)
}

/// Refuses, at planning, a call whose arguments the declaration excludes by
/// their number or, whatever their values, by their types.
///
/// # Errors
///
/// As [`check_count`] and [`crate::convert::check_arg_types`], carrying the
/// typed error.
pub fn check_signature(
    callee: &Callee<'_>,
    declared: &[ArgType],
    arg_types: &[DataType],
) -> DFResult<()> {
    check_type_count(callee, declared, arg_types.len())
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    crate::convert::check_arg_types(callee, declared, arg_types)
}

/// [`check_count`] for a procedure or an algorithm.
///
/// # Errors
///
/// As [`check_count`].
pub fn check_named_count(
    callee: &Callee<'_>,
    args: &[NamedArgType],
    given: usize,
) -> Result<(), uni_common::UniError> {
    let signature = || {
        let shown: Vec<String> = args.iter().map(argument_text).collect();
        format!("{}({})", callee.name, shown.join(", "))
    };
    check_count(callee, Arity::of_named(args), signature, given)
}

/// The type `declared` as a query writes it.
fn type_name(declared: &ArgType) -> String {
    match declared {
        ArgType::Primitive(t) if t.is_integer() => "INTEGER".to_owned(),
        ArgType::Primitive(t) if t.is_floating() => "FLOAT".to_owned(),
        ArgType::Primitive(DataType::Boolean) => "BOOLEAN".to_owned(),
        ArgType::Primitive(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => {
            "STRING".to_owned()
        }
        ArgType::Primitive(other) => other.to_string(),
        ArgType::CypherValue => "ANY".to_owned(),
        ArgType::Vector { len: 0, .. } => "LIST".to_owned(),
        ArgType::Vector { len, .. } => format!("VECTOR({len})"),
        ArgType::Variadic(item) => format!("{}...", type_name(item)),
    }
}

/// One argument of a procedure's signature: name, type and default.
fn argument_text(arg: &NamedArgType) -> String {
    let shown = format!("{}: {}", arg.name, type_name(&arg.ty));
    match &arg.default {
        None => shown,
        Some(default) => {
            let value = crate::convert::argument_value(&ColumnarValue::Scalar(default.clone()));
            match value {
                Ok(uni_common::Value::String(s)) => format!("{shown} = '{s}'"),
                Ok(value) => format!("{shown} = {value}"),
                Err(_) => format!("{shown} = {default}"),
            }
        }
    }
}

/// The scalars of the declared arguments a call with `given` ones leaves out.
///
/// Empty when nothing is left out. The call must have passed
/// [`check_named_count`], or be one the procedure checks by itself: from the
/// first argument without a default on, nothing is filled in.
///
/// # Errors
///
/// For a default of `NULL` under an Arrow type that has no `NULL` scalar.
pub fn omitted_arguments(args: &[NamedArgType], given: usize) -> DFResult<Vec<ColumnarValue>> {
    args.iter()
        .skip(given)
        .map_while(|a| a.default.as_ref().map(|default| (&a.ty, default)))
        .map(|(ty, default)| {
            // As a `NULL` the caller writes: a scalar of the declared type.
            let scalar = match ty {
                ArgType::Primitive(t) if default.is_null() => ScalarValue::try_from(t)?,
                _ => default.clone(),
            };
            Ok(ColumnarValue::Scalar(scalar))
        })
        .collect()
}

/// Whether `declared` travels as encoded values, whose `NULL` may be encoded.
fn carries_values(declared: Option<&ArgType>) -> bool {
    matches!(declared, None | Some(ArgType::CypherValue))
}

/// Whether the scalar argument `value` is a Cypher `NULL`.
fn scalar_is_null(value: &ScalarValue, declared: Option<&ArgType>) -> bool {
    match value {
        ScalarValue::LargeBinary(Some(bytes)) if carries_values(declared) => {
            uni_common::cypher_value_codec::is_null(bytes)
        }
        other => other.is_null(),
    }
}

/// The rows in which the argument column `array` is not `NULL`; `None` when
/// no row is.
fn array_validity(array: &dyn Array, declared: Option<&ArgType>) -> Option<NullBuffer> {
    let outer = array.logical_nulls().filter(|n| n.null_count() > 0);
    let encoded = array
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .filter(|_| carries_values(declared));
    let Some(encoded) = encoded else {
        return outer;
    };
    let valid = BooleanBuffer::collect_bool(encoded.len(), |row| {
        encoded.is_valid(row) && !uni_common::cypher_value_codec::is_null(encoded.value(row))
    });
    let valid = NullBuffer::new(valid);
    (valid.null_count() > 0).then_some(valid)
}

/// Calls `function` on `rows` rows under the null policy it declares.
///
/// `args` are its arguments as [`crate::convert::convert_args`] returns them.
/// With [`NullHandling::PropagateNulls`], the function is called with the rows
/// that hold no `NULL` only, not at all when there is none, and the others are
/// `NULL` in the result. The caller converts the result to the declared type.
///
/// # Errors
///
/// The error of the function; [`FnError::CODE_TYPE_COERCION`] for a result
/// that has not one value per row it was called with.
pub fn invoke_scalar(
    function: &dyn ScalarPluginFn,
    signature: &FnSignature,
    args: &[ColumnarValue],
    rows: usize,
) -> Result<ColumnarValue, FnError> {
    if signature.null_handling == NullHandling::UserHandled || rows == 0 {
        return function.invoke(args, rows);
    }
    let mut valid: Option<NullBuffer> = None;
    let mut all_null = false;
    for (i, arg) in args.iter().enumerate() {
        let declared = declared_arg_type(&signature.args, i);
        match arg {
            ColumnarValue::Scalar(s) => all_null |= scalar_is_null(s, declared),
            ColumnarValue::Array(a) => {
                valid = NullBuffer::union(valid.as_ref(), array_validity(a, declared).as_ref());
            }
        }
    }
    all_null |= valid.as_ref().is_some_and(|v| v.null_count() == v.len());
    if all_null {
        let null = ScalarValue::try_from(&argtype_to_arrow(&signature.returns))
            .map_err(|e| failed("a NULL result", &e))?;
        return Ok(ColumnarValue::Scalar(null));
    }
    let Some(valid) = valid else {
        return function.invoke(args, rows);
    };

    let keep = BooleanArray::new(valid.inner().clone(), None);
    let kept = rows - valid.null_count();
    let args = args
        .iter()
        .map(|arg| match arg {
            ColumnarValue::Array(a) => arrow::compute::filter(a, &keep)
                .map(ColumnarValue::Array)
                .map_err(|e| failed("the rows without a NULL", &e)),
            scalar => Ok(scalar.clone()),
        })
        .collect::<Result<Vec<_>, FnError>>()?;
    let made = function
        .invoke(&args, kept)?
        .into_array(kept)
        .map_err(|e| failed("the result", &e))?;
    if made.len() != kept {
        return Err(FnError::new(
            FnError::CODE_TYPE_COERCION,
            format!(
                "the function returned {} values for {kept} rows",
                made.len()
            ),
        ));
    }
    // Each kept row takes the next value, every other row a NULL.
    let mut next = 0u32;
    let places: UInt32Array = valid
        .iter()
        .map(|is_valid| {
            is_valid.then(|| {
                let place = next;
                next += 1;
                place
            })
        })
        .collect();
    arrow::compute::take(&made, &places, None)
        .map(ColumnarValue::Array)
        .map_err(|e| failed("the result", &e))
}

/// The error of an Arrow operation on `what` of a call.
fn failed(what: &str, error: &dyn fmt::Display) -> FnError {
    FnError::new(
        FnError::CODE_TYPE_COERCION,
        format!("{what} could not be built: {error}"),
    )
}

/// The rows of `values` an aggregate that skips `NULL` is given, and their
/// number.
///
/// `values` are its argument columns, `rows` long, as
/// [`crate::convert::convert_arg_arrays`] returns them. An aggregate of no
/// arguments is given every row.
///
/// # Errors
///
/// An Arrow error from selecting the rows.
pub fn skip_null_rows<'a>(
    values: &'a [ArrayRef],
    declared: &[ArgType],
    policy: NullHandling,
    rows: usize,
) -> DFResult<(Cow<'a, [ArrayRef]>, usize)> {
    if policy == NullHandling::UserHandled {
        return Ok((Cow::Borrowed(values), rows));
    }
    let mut valid: Option<NullBuffer> = None;
    for (i, array) in values.iter().enumerate() {
        let nulls = array_validity(array, declared_arg_type(declared, i));
        valid = NullBuffer::union(valid.as_ref(), nulls.as_ref());
    }
    let Some(valid) = valid else {
        return Ok((Cow::Borrowed(values), rows));
    };
    let kept = rows - valid.null_count();
    let keep = BooleanArray::new(valid.into_inner(), None);
    let values = values
        .iter()
        .map(|array| arrow::compute::filter(array, &keep))
        .collect::<Result<Vec<_>, _>>()
        .map_err(DataFusionError::from)?;
    Ok((Cow::Owned(values), kept))
}

/// Whether one of the arguments of a procedure call is `NULL`.
#[must_use]
pub fn any_null(args: &[ColumnarValue], declared: &[NamedArgType]) -> bool {
    args.iter().enumerate().any(|(i, arg)| {
        let ty = declared.get(i).map(|a| &a.ty);
        match arg {
            ColumnarValue::Scalar(s) => scalar_is_null(s, ty),
            ColumnarValue::Array(a) => array_validity(a, ty).is_some(),
        }
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::Int64Array;
    use datafusion::logical_expr::Volatility;
    use uni_common::{Value, cypher_value_codec};

    use super::*;
    use crate::convert::CalleeKind;
    use crate::traits::procedure::ArgNames;

    fn int() -> ArgType {
        ArgType::Primitive(DataType::Int64)
    }

    fn named(name: &str, ty: ArgType, default: Option<ScalarValue>) -> NamedArgType {
        NamedArgType {
            name: name.into(),
            ty,
            names: ArgNames::Nothing,
            default,
            doc: String::new(),
        }
    }

    /// Adds its two arguments, and counts the rows it was called with.
    struct Add {
        signature: FnSignature,
        seen: AtomicUsize,
    }

    impl Add {
        fn new(null_handling: NullHandling) -> Self {
            Self {
                signature: FnSignature {
                    null_handling,
                    ..FnSignature::new(vec![int(), int()], int(), Volatility::Immutable)
                },
                seen: AtomicUsize::new(0),
            }
        }

        fn call(&self, args: &[ColumnarValue], rows: usize) -> Vec<Option<i64>> {
            let made = invoke_scalar(self, &self.signature, args, rows).unwrap();
            let made = made.into_array(rows).unwrap();
            let made = made.as_any().downcast_ref::<Int64Array>().unwrap();
            made.iter().collect()
        }
    }

    impl ScalarPluginFn for Add {
        fn signature(&self) -> &FnSignature {
            &self.signature
        }

        fn invoke(&self, args: &[ColumnarValue], rows: usize) -> Result<ColumnarValue, FnError> {
            self.seen.fetch_add(rows, Ordering::Relaxed);
            let columns = ColumnarValue::values_to_arrays(args).unwrap();
            let column = |i: usize| columns[i].as_any().downcast_ref::<Int64Array>().unwrap();
            let sum: Int64Array = column(0)
                .iter()
                .zip(column(1).iter())
                .map(|(a, b)| Some(a.unwrap_or(-100) + b.unwrap_or(-100)))
                .collect();
            Ok(ColumnarValue::Array(Arc::new(sum)))
        }
    }

    fn ints(values: Vec<Option<i64>>) -> ColumnarValue {
        ColumnarValue::Array(Arc::new(Int64Array::from(values)))
    }

    #[test]
    fn a_propagated_null_never_reaches_the_function() {
        let add = Add::new(NullHandling::PropagateNulls);
        let a = ints(vec![Some(1), None, Some(3), Some(4)]);
        let b = ints(vec![Some(10), Some(20), None, Some(40)]);
        assert_eq!(
            add.call(&[a.clone(), b], 4),
            [Some(11), None, None, Some(44)]
        );
        assert_eq!(add.seen.load(Ordering::Relaxed), 2);

        // A NULL constant leaves nothing to call the function with.
        let null = ColumnarValue::Scalar(ScalarValue::Int64(None));
        assert_eq!(add.call(&[a, null], 4), [None; 4]);
        assert_eq!(add.seen.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn a_function_that_handles_nulls_gets_them() {
        let add = Add::new(NullHandling::UserHandled);
        let a = ints(vec![Some(1), None]);
        let b = ColumnarValue::Scalar(ScalarValue::Int64(Some(1)));
        // The scalar stands for one value here, so both rows go one by one.
        assert_eq!(
            add.call(&[a, ints(vec![Some(1), Some(1)])], 2),
            [Some(2), Some(-99)]
        );
        assert_eq!(add.call(&[ints(vec![None]), b], 1), [Some(-99)]);
    }

    /// The transport of any value has a NULL of its own, beside Arrow's.
    #[test]
    fn an_encoded_null_is_a_null() {
        let encoded = |v: &Value| Some(cypher_value_codec::encode(v));
        let cells = [encoded(&Value::Int(1)), encoded(&Value::Null), None];
        let column: ArrayRef = Arc::new(LargeBinaryArray::from_iter(cells));
        let valid = array_validity(&column, Some(&ArgType::CypherValue)).unwrap();
        assert_eq!(valid.iter().collect::<Vec<_>>(), [true, false, false]);

        let values = [Arc::clone(&column)];
        let any = [ArgType::CypherValue];
        let (kept, rows) = skip_null_rows(&values, &any, NullHandling::PropagateNulls, 3).unwrap();
        assert_eq!((kept[0].len(), rows), (1, 1));
        let (all, rows) = skip_null_rows(&values, &any, NullHandling::UserHandled, 3).unwrap();
        assert_eq!((all[0].len(), rows), (3, 3));

        // Raw bytes are not an encoding, whatever they begin with.
        let raw = ArgType::Primitive(DataType::LargeBinary);
        assert_eq!(array_validity(&column, Some(&raw)).unwrap().null_count(), 1);
    }

    #[test]
    fn a_wrong_count_is_refused_and_shows_the_signature() {
        let callee = Callee::function("t.f");
        let two = [int(), ArgType::Primitive(DataType::Utf8)];
        assert!(check_type_count(&callee, &two, 2).is_ok());
        for given in [0, 1, 3] {
            let err = check_type_count(&callee, &two, given).unwrap_err();
            assert!(matches!(err, uni_common::UniError::Parse { .. }));
            let shown = err.to_string();
            for part in [
                "InvalidNumberOfArguments",
                "plugin function `t.f` takes 2 arguments",
                &format!("got {given}"),
                "t.f(INTEGER, STRING)",
            ] {
                assert!(shown.contains(part), "{part}: {shown}");
            }
        }
        let rest = [int(), ArgType::Variadic(Box::new(int()))];
        assert!(check_type_count(&callee, &rest, 0).is_err());
        assert!(check_type_count(&callee, &rest, 1).is_ok());
        assert!(check_type_count(&callee, &rest, 5).is_ok());
    }

    #[test]
    fn an_argument_with_a_default_may_be_left_out() {
        let callee = Callee::new(CalleeKind::Procedure, "t.p");
        let ten = Some(ScalarValue::Int64(Some(10)));
        let args = [
            named("label", ArgType::Primitive(DataType::Utf8), None),
            named("k", int(), ten.clone()),
            named("limit", int(), Some(ScalarValue::Null)),
        ];
        assert!(check_named_count(&callee, &args, 1).is_ok());
        assert!(check_named_count(&callee, &args, 3).is_ok());
        assert!(check_named_count(&callee, &args, 0).is_err());
        let shown = check_named_count(&callee, &args, 4)
            .unwrap_err()
            .to_string();
        assert!(shown.contains("takes 1 to 3 arguments, got 4"), "{shown}");
        assert!(shown.contains("label: STRING, k: INTEGER = 10"), "{shown}");

        let filled = omitted_arguments(&args, 1).unwrap();
        let scalars: Vec<_> = filled
            .iter()
            .map(|a| match a {
                ColumnarValue::Scalar(s) => s.clone(),
                ColumnarValue::Array(_) => panic!("an array"),
            })
            .collect();
        assert_eq!(
            scalars,
            [ScalarValue::Int64(Some(10)), ScalarValue::Int64(None)]
        );
        assert!(omitted_arguments(&args, 3).unwrap().is_empty());

        // A default before a required argument cannot be used by position.
        let middle = [named("k", int(), ten), named("dst", int(), None)];
        assert_eq!(Arity::of_named(&middle).least, 2);
    }
}
