// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Functions whose result can be far larger than their arguments.
//!
//! `range(1, 2000000000)` and `lpad('a', 9000000000, 'b')` name a size, and the
//! code that built the result allocated it: the process aborted, or a column's
//! 32-bit offsets overflowed. Each such function is measured first, against
//! what the statement may still use ([`uni_common::statement_limits`]):
//!
//! - [`RangeSpan`] is the one implementation of `range()`, for the columnar
//!   function, the row evaluator and `UNWIND`;
//! - `concat` is the library's concatenation of texts, which `+` runs, behind
//!   a check of the sum of the lengths.

// Rust guideline compliant

use std::hash::{Hash, Hasher};
use std::sync::{Arc, LazyLock};

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, FieldRef};
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::{
    ColumnarValue, Expr as DfExpr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature,
};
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

/// The library's `concat`, which asks for room before it runs.
#[derive(Debug)]
struct Guarded {
    inner: Arc<ScalarUDF>,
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
            let bytes = columns
                .iter()
                .fold(0, |n: usize, c| n.saturating_add(c.bytes(row)));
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

/// The texts `args` one after another, as one text.
///
/// Not a function a query can call: `+` is.
pub(crate) fn concat(args: Vec<DfExpr>) -> DfExpr {
    static CONCAT: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
        Arc::new(ScalarUDF::new_from_impl(Guarded {
            inner: datafusion::functions::string::concat(),
        }))
    });
    CONCAT.call(args)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Field;
    use datafusion::common::ScalarValue;
    use datafusion::config::ConfigOptions;

    fn joined(args: Vec<ScalarValue>) -> DFResult<ScalarValue> {
        let DfExpr::ScalarFunction(call) = concat(vec![]) else {
            unreachable!("a call of a function");
        };
        let udf = call.func;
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
    fn texts_are_joined_once_there_is_room_for_them() {
        assert_eq!(joined(vec![text("ab"), text("c")]).unwrap(), text("abc"));
        let long = "x".repeat(1 << 20);
        let e = joined(vec![text(&long); 1100]).unwrap_err();
        assert!(e.to_string().contains("memory limit"), "{e}");
    }
}
