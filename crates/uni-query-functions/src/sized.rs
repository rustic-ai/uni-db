// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Functions whose result can be far larger than their arguments.
//!
//! `range(1, 2000000000)` and `repeat('ab', 9000000000)` name a size, and the
//! code that built the result allocated it: the process aborted, or a column's
//! 32-bit offsets overflowed. Each such function is measured first, against
//! what the statement may still use ([`uni_common::statement_limits`]):
//!
//! - [`RangeSpan`] is the one implementation of `range()`, for the columnar
//!   function, the row evaluator and `UNWIND`;
//! - [`register`] puts a check in front of the library functions a query can
//!   call by name. A function added to that library with an output size of its
//!   own choosing belongs in [`GUARDED`].

// Rust guideline compliant

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::compute::cast;
use arrow::datatypes::{
    DataType, FieldRef, Int64Type, IntervalMonthDayNanoType, IntervalUnit, TimeUnit,
    TimestampNanosecondType,
};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
};
use datafusion::prelude::SessionContext;
use uni_common::statement_limits::{OutputSize, reserve_elements};
use uni_common::{UniError, Value};

use crate::expr_eval::to_datafusion_err;

/// The elements of `range(start, end, step)`, counted but not made.
#[derive(Clone, Copy, Debug)]
pub struct RangeSpan {
    start: i64,
    step: i64,
    len: usize,
}

impl RangeSpan {
    /// The range from `start` to `end`, both included, by `step`, known to fit
    /// the statement as a list.
    ///
    /// # Errors
    ///
    /// As [`Self::counted`], and `UniError::MemoryLimitExceeded` for more
    /// elements than the statement has room for.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_query_functions::sized::RangeSpan;
    ///
    /// let span = RangeSpan::new(5, 1, -2)?;
    /// assert_eq!(span.iter().collect::<Vec<_>>(), [5, 3, 1]);
    /// assert!(RangeSpan::new(1, i64::MAX, 1).is_err());
    /// # Ok::<(), uni_common::UniError>(())
    /// ```
    pub fn new(start: i64, end: i64, step: i64) -> Result<Self, UniError> {
        let span = Self::counted(start, end, step)?;
        reserve_elements(span.len, size_of::<Value>())?;
        Ok(span)
    }

    /// The range from `start` to `end`, both included, by `step`, for a caller
    /// that accounts for the elements itself.
    ///
    /// # Errors
    ///
    /// `UniError::InvalidArgument` for a zero step.
    pub fn counted(start: i64, end: i64, step: i64) -> Result<Self, UniError> {
        if step == 0 {
            return Err(UniError::InvalidArgument {
                arg: "step".into(),
                message: "ArgumentError: NumberOutOfRange - range() step cannot be zero".into(),
            });
        }
        let len = if (step > 0) == (start <= end) || start == end {
            usize::try_from(start.abs_diff(end) / step.unsigned_abs())
                .unwrap_or(usize::MAX)
                .saturating_add(1)
        } else {
            0
        };
        Ok(Self { start, step, len })
    }

    /// How many elements there are.
    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether there are none: `step` leads away from `end`.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The elements in order.
    pub fn iter(&self) -> impl Iterator<Item = i64> + use<> {
        let Self { start, step, len } = *self;
        // The last element is at most `end`, so none before it overflows; the
        // one after it, computed but never read, may.
        std::iter::successors(Some(start), move |i| Some(i.wrapping_add(step))).take(len)
    }

    /// The elements as a list value.
    #[must_use]
    pub fn to_value(&self) -> Value {
        Value::List(self.iter().map(Value::Int).collect())
    }
}

/// An upper bound, in bytes, of what one row makes of its arguments.
type RowBytes = fn(&[Arg], usize) -> DFResult<usize>;

/// Every library function whose output size an argument, or the product of
/// two, decides; and that size.
const GUARDED: &[(&str, RowBytes)] = &[
    ("array_repeat", |a, row| {
        Ok(a[1].count(row)?.saturating_mul(a[0].bytes(row)))
    }),
    ("array_resize", |a, row| {
        let fill = a.get(2).map_or(8, |fill| fill.bytes(row).max(8));
        Ok(a[1].count(row)?.saturating_mul(fill))
    }),
    ("array_to_string", |a, row| {
        // Each element is one delimiter, and prints as at most 32 bytes when it
        // is not text.
        let (list, delimiter) = (a[0].bytes(row), a[1].bytes(row));
        Ok(list.saturating_mul(32 + delimiter))
    }),
    ("concat", |a, row| Ok(sum(a, row))),
    ("concat_ws", |a, row| {
        Ok(sum(a, row).saturating_add(a[0].bytes(row).saturating_mul(a.len())))
    }),
    ("generate_series", |a, row| {
        Ok(series_len(a, row)?.saturating_mul(16))
    }),
    ("lpad", padded),
    ("regexp_replace", |a, row| {
        // Every position matches at most once, and a reference in the
        // replacement (`\1`, two bytes) stands for at most what matched.
        let (text, with) = (a[0].bytes(row), a[2].bytes(row));
        Ok((text + 1).saturating_mul(with + 1))
    }),
    ("repeat", |a, row| {
        Ok(a[1].count(row)?.saturating_mul(a[0].bytes(row)))
    }),
    ("replace", |a, row| {
        let (Some(text), Some(from)) = (a[0].text(row), a[1].text(row)) else {
            return Ok(0);
        };
        Ok(replaced_len(text, from, a[2].bytes(row)))
    }),
    ("rpad", padded),
    ("translate", |a, row| Ok(a[0].bytes(row).saturating_mul(4))),
];

/// Bytes of `text` with every `from` replaced by `to` bytes.
#[must_use]
pub fn replaced_len(text: &str, from: &str, to: usize) -> usize {
    text.matches(from)
        .count()
        .saturating_mul(to)
        .saturating_add(text.len())
}

fn sum(args: &[Arg], row: usize) -> usize {
    args.iter()
        .fold(0, |n: usize, a| n.saturating_add(a.bytes(row)))
}

fn padded(args: &[Arg], row: usize) -> DFResult<usize> {
    let fill = args.get(2).and_then(|a| a.text(row)).unwrap_or(" ");
    let widest = |s: &str| s.chars().map(char::len_utf8).max().unwrap_or(1);
    let width = widest(args[0].text(row).unwrap_or_default()).max(widest(fill));
    Ok(args[1].count(row)?.saturating_mul(width))
}

/// How many elements `generate_series(start, stop, step)` has.
fn series_len(args: &[Arg], row: usize) -> DFResult<usize> {
    if args.iter().any(|a| a.is_null(row)) {
        return Ok(0);
    }
    let last = args.get(1).unwrap_or(&args[0]);
    let (first, step) = (args.len() > 1).then(|| &args[0]).zip(args.get(2)).map_or(
        ((args.len() > 1).then(|| &args[0]), None),
        |(first, step)| (Some(first), Some(step)),
    );
    let point = |a: &Arg| -> DFResult<i64> {
        match a.values.data_type() {
            t if t.is_integer() => a.integer(row),
            _ => {
                let at = DataType::Timestamp(TimeUnit::Nanosecond, None);
                let at = cast(&a.values, &at)?;
                Ok(at
                    .as_primitive::<TimestampNanosecondType>()
                    .value(a.at(row)))
            }
        }
    };
    let span = point(last)?.abs_diff(first.map_or(Ok(0), point)?);
    let step = match step {
        None => 1,
        Some(a) if a.values.data_type().is_integer() => a.integer(row)?.unsigned_abs(),
        Some(a) => {
            let by = DataType::Interval(IntervalUnit::MonthDayNano);
            let by = cast(&a.values, &by)?;
            let by = by
                .as_primitive::<IntervalMonthDayNanoType>()
                .value(a.at(row));
            // At least so long: the shortest month, and the day a clock change
            // shortens.
            const HOUR: u64 = 3_600_000_000_000;
            u64::from(by.months.unsigned_abs())
                .saturating_mul(28 * 23 * HOUR)
                .saturating_add(u64::from(by.days.unsigned_abs()).saturating_mul(23 * HOUR))
                .saturating_add(by.nanoseconds.unsigned_abs())
        }
    };
    Ok(usize::try_from(span / step.max(1))
        .unwrap_or(usize::MAX)
        .saturating_add(1))
}

/// One argument of a call: a column, or one value for every row.
struct Arg {
    values: ArrayRef,
    constant: bool,
}

impl Arg {
    fn new(value: &ColumnarValue) -> DFResult<Self> {
        Ok(match value {
            ColumnarValue::Array(values) => Self {
                values: Arc::clone(values),
                constant: false,
            },
            ColumnarValue::Scalar(value) => Self {
                values: value.to_array()?,
                constant: true,
            },
        })
    }

    fn at(&self, row: usize) -> usize {
        if self.constant { 0 } else { row }
    }

    fn is_null(&self, row: usize) -> bool {
        self.values.is_null(self.at(row))
    }

    fn text(&self, row: usize) -> Option<&str> {
        if self.is_null(row) {
            return None;
        }
        let at = self.at(row);
        match self.values.data_type() {
            DataType::Utf8 => Some(self.values.as_string::<i32>().value(at)),
            DataType::LargeUtf8 => Some(self.values.as_string::<i64>().value(at)),
            DataType::Utf8View => Some(self.values.as_string_view().value(at)),
            _ => None,
        }
    }

    /// The size this argument asks for; none if it is null or negative.
    fn count(&self, row: usize) -> DFResult<usize> {
        if self.is_null(row) {
            return Ok(0);
        }
        Ok(usize::try_from(self.integer(row)?).unwrap_or(0))
    }

    fn integer(&self, row: usize) -> DFResult<i64> {
        let at = self.at(row);
        let value = cast(&self.values.slice(at, 1), &DataType::Int64)?;
        if value.is_null(0) {
            // Past the range of an integer: more than any limit.
            return Ok(i64::MAX);
        }
        Ok(value.as_primitive::<Int64Type>().value(0))
    }

    fn bytes(&self, row: usize) -> usize {
        if let Some(text) = self.text(row) {
            return text.len();
        }
        if self.is_null(row) {
            return 0;
        }
        self.values
            .slice(self.at(row), 1)
            .to_data()
            .get_slice_memory_size()
            .unwrap_or(0)
    }
}

/// A library function that asks for room before it runs.
#[derive(Debug)]
struct Guarded {
    inner: Arc<ScalarUDF>,
    row_bytes: RowBytes,
}

impl PartialEq for Guarded {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

impl Eq for Guarded {}

impl Hash for Guarded {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.inner.hash(state);
    }
}

impl Guarded {
    fn invoke_checked(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let columns = args
            .args
            .iter()
            .map(Arg::new)
            .collect::<DFResult<Vec<_>>>()?;
        let mut size = OutputSize::new();
        let mut in_one_go = true;
        for row in 0..args.number_rows {
            let bytes = (self.row_bytes)(&columns, row)?;
            // One row has to fit whatever the others do.
            uni_common::statement_limits::reserve(bytes).map_err(to_datafusion_err)?;
            in_one_go &= bytes < i32::MAX as usize && size.add(bytes).is_ok();
        }
        if in_one_go {
            return self.inner.invoke_with_args(args);
        }
        // The rows' bounds do not fit together; what they really take may.
        let mut size = OutputSize::new();
        let mut rows = Vec::with_capacity(args.number_rows);
        for row in 0..args.number_rows {
            let one = ScalarFunctionArgs {
                args: args
                    .args
                    .iter()
                    .map(|a| match a {
                        ColumnarValue::Array(a) => ColumnarValue::Array(a.slice(row, 1)),
                        scalar => scalar.clone(),
                    })
                    .collect(),
                arg_fields: args.arg_fields.clone(),
                number_rows: 1,
                return_field: Arc::clone(&args.return_field),
                config_options: Arc::clone(&args.config_options),
            };
            let made = self.inner.invoke_with_args(one)?.into_array(1)?;
            size.add(made.to_data().get_slice_memory_size()?)
                .map_err(to_datafusion_err)?;
            rows.push(made);
        }
        let rows: Vec<&dyn Array> = rows.iter().map(AsRef::as_ref).collect();
        Ok(ColumnarValue::Array(arrow::compute::concat(&rows)?))
    }
}

impl ScalarUDFImpl for Guarded {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> DFResult<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DFResult<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> DFResult<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        self.invoke_checked(args)
    }
}

/// Replaces the [`GUARDED`] library functions of `ctx` by checked ones.
///
/// # Errors
///
/// `DataFusionError::Internal` if the library no longer has one of them.
pub(crate) fn register(ctx: &SessionContext) -> DFResult<()> {
    for (name, row_bytes) in GUARDED {
        // By reference: `ctx.state()` would copy the whole function registry, and
        // every statement comes through here.
        let inner = ctx
            .state_ref()
            .read()
            .scalar_functions()
            .get(*name)
            .cloned()
            .ok_or_else(|| DataFusionError::Internal(format!("no library function '{name}'")))?;
        ctx.register_udf(ScalarUDF::new_from_impl(Guarded {
            inner,
            row_bytes: *row_bytes,
        }));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Field;
    use datafusion::common::ScalarValue;
    use datafusion::config::ConfigOptions;

    fn call(name: &str, args: Vec<ScalarValue>) -> DFResult<ScalarValue> {
        let ctx = SessionContext::new();
        register(&ctx)?;
        let udf = Arc::clone(&ctx.state().scalar_functions()[name]);
        let types: Vec<DataType> = args.iter().map(ScalarValue::data_type).collect();
        let arg_fields: Vec<FieldRef> = types
            .iter()
            .map(|t| Arc::new(Field::new("a", t.clone(), true)))
            .collect();
        let refs: Vec<Option<&ScalarValue>> = args.iter().map(Some).collect();
        let return_field = udf.return_field_from_args(ReturnFieldArgs {
            arg_fields: &arg_fields,
            scalar_arguments: &refs,
        })?;
        let made = udf.invoke_with_args(ScalarFunctionArgs {
            args: args.into_iter().map(ColumnarValue::Scalar).collect(),
            arg_fields,
            number_rows: 1,
            return_field,
            config_options: Arc::new(ConfigOptions::new()),
        })?;
        ScalarValue::try_from_array(&made.into_array(1)?, 0)
    }

    fn text(s: &str) -> ScalarValue {
        ScalarValue::Utf8(Some(s.to_owned()))
    }

    fn int(i: i64) -> ScalarValue {
        ScalarValue::Int64(Some(i))
    }

    #[test]
    fn a_range_counts_its_elements_before_making_them() {
        for (start, end, step, want) in [
            (1, 3, 1, vec![1, 2, 3]),
            (3, 1, -1, vec![3, 2, 1]),
            (1, 1, 5, vec![1]),
            (1, 1, -5, vec![1]),
            (1, 3, -1, vec![]),
            (3, 1, 1, vec![]),
            (i64::MAX - 1, i64::MAX, 2, vec![i64::MAX - 1]),
            (i64::MAX - 1, i64::MAX, 1, vec![i64::MAX - 1, i64::MAX]),
            (
                i64::MIN,
                i64::MAX,
                i64::MAX,
                vec![i64::MIN, -1, i64::MAX - 1],
            ),
        ] {
            let span = RangeSpan::new(start, end, step).unwrap();
            assert_eq!(span.iter().collect::<Vec<_>>(), want);
            assert_eq!((span.len(), span.is_empty()), (want.len(), want.is_empty()));
        }
        assert!(RangeSpan::new(1, 1, 0).is_err());
        for (start, end, step) in [
            (1, 2_000_000_000, 1),
            (i64::MIN, i64::MAX, 1),
            (i64::MAX, i64::MIN, -1),
        ] {
            let e = RangeSpan::new(start, end, step).unwrap_err();
            assert!(matches!(e, UniError::MemoryLimitExceeded { .. }), "{e}");
        }
    }

    #[test]
    fn library_functions_answer_as_before_and_refuse_what_is_too_large() {
        assert_eq!(
            call("repeat", vec![text("ab"), int(3)]).unwrap(),
            text("ababab")
        );
        assert_eq!(
            call("replace", vec![text("aXbX"), text("X"), text("--")]).unwrap(),
            text("a--b--")
        );
        let long = "x".repeat(1 << 20);
        for (name, args) in [
            ("repeat", vec![text("ab"), int(1 << 40)]),
            ("lpad", vec![text("ab"), int(1 << 40)]),
            ("rpad", vec![text("ab"), int(1 << 40), text("é")]),
            ("replace", vec![text(&long), text("x"), text(&long)]),
            ("concat_ws", vec![text(&long); 1100]),
            (
                "regexp_replace",
                vec![text(&long), text("x"), text(&long), text("g")],
            ),
            ("generate_series", vec![int(1), int(1 << 40)]),
            ("generate_series", vec![int(1), int(1 << 40), int(2)]),
            ("array_repeat", vec![int(1), int(1 << 40)]),
        ] {
            let e = call(name, args).expect_err(name);
            assert!(e.to_string().contains("memory limit"), "{name}: {e}");
        }
    }

    /// The same names, and every alias, reach the checked function.
    #[test]
    fn an_alias_is_checked_too() {
        let ctx = SessionContext::new();
        register(&ctx).unwrap();
        for name in ["list_repeat", "list_resize", "list_to_string", "array_join"] {
            let udf = Arc::clone(&ctx.state().scalar_functions()[name]);
            assert!(udf.inner().as_ref().downcast_ref::<Guarded>().is_some());
        }
    }
}
