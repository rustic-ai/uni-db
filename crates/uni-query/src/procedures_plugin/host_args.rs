// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Shared helpers for host-coupled procedure plugins
//! (`uni.vector.query`, `uni.fts.query`, `uni.search`).
//!
//! Two small responsibilities:
//! - Down-cast `ProcedureContext::host` to [`QueryProcedureHost`] with a
//!   uniform error.
//! - Convert `&[ColumnarValue]` (what the plugin invoke receives) back
//!   into the `Vec<uni_common::Value>` shape the legacy `run_*`
//!   helpers expect. Complex types travel as LargeBinary JSON between
//!   the dispatcher (`value_to_columnar`) and us; decode them back.

use datafusion::logical_expr::ColumnarValue;
use datafusion::scalar::ScalarValue;
use uni_common::Value;
use uni_plugin::FnError;
use uni_plugin::traits::procedure::{ArgNames, NamedArgType, ProcedureContext};
use uni_plugin::traits::scalar::ArgType;

use crate::query::executor::procedure_host::QueryProcedureHost;

// Rust guideline compliant

/// Build a required (no-default) named procedure argument.
pub(super) fn arg(name: &str, ty: ArgType, doc: &str) -> NamedArgType {
    NamedArgType {
        name: smol_str::SmolStr::new(name),
        names: ArgNames::Nothing,
        ty,
        default: None,
        doc: doc.to_owned(),
    }
}

/// Build a required argument whose value names something in the catalog.
pub(super) fn naming_arg(name: &str, ty: ArgType, names: ArgNames, doc: &str) -> NamedArgType {
    NamedArgType {
        names,
        ..arg(name, ty, doc)
    }
}

/// Build a named procedure argument carrying a default value.
pub(super) fn arg_with_default(
    name: &str,
    ty: ArgType,
    default: ScalarValue,
    doc: &str,
) -> NamedArgType {
    NamedArgType {
        name: smol_str::SmolStr::new(name),
        names: ArgNames::Nothing,
        ty,
        default: Some(default),
        doc: doc.to_owned(),
    }
}

/// Down-cast the procedure's host to a [`QueryProcedureHost`] or return a
/// uniform error tagged with the calling procedure name.
pub(super) fn require_host<'a>(
    ctx: &'a ProcedureContext<'_>,
    procedure: &str,
) -> Result<&'a QueryProcedureHost, FnError> {
    ctx.host
        .and_then(|h| h.as_any().downcast_ref::<QueryProcedureHost>())
        .ok_or_else(|| {
            FnError::new(
                0x701,
                format!(
                    "{procedure}: requires QueryProcedureHost (host not bound on ProcedureContext)"
                ),
            )
        })
}

/// Convert a `ColumnarValue` (`ScalarValue::*` literal or `LargeBinary`
/// JSON envelope produced by `procedure_call::value_to_columnar`) back
/// into a `uni_common::Value`.
pub(super) fn columnar_to_value(cv: &ColumnarValue) -> Result<Value, FnError> {
    let unreadable = |what: String| FnError::new(FnError::CODE_TYPE_COERCION, what);
    Ok(match cv {
        ColumnarValue::Scalar(ScalarValue::Null) => Value::Null,
        ColumnarValue::Scalar(ScalarValue::Boolean(Some(b))) => Value::Bool(*b),
        ColumnarValue::Scalar(ScalarValue::Boolean(None)) => Value::Null,
        ColumnarValue::Scalar(ScalarValue::Int64(Some(i))) => Value::Int(*i),
        ColumnarValue::Scalar(ScalarValue::Int32(Some(i))) => Value::Int(i64::from(*i)),
        ColumnarValue::Scalar(ScalarValue::UInt64(Some(u))) => {
            Value::Int(i64::try_from(*u).map_err(|_| {
                unreadable(format!("procedure argument {u} does not fit an integer"))
            })?)
        }
        ColumnarValue::Scalar(ScalarValue::Float64(Some(f))) => Value::Float(*f),
        ColumnarValue::Scalar(ScalarValue::Float32(Some(f))) => Value::Float(f64::from(*f)),
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(s)))
        | ColumnarValue::Scalar(ScalarValue::LargeUtf8(Some(s))) => Value::String(s.clone()),
        ColumnarValue::Scalar(ScalarValue::Binary(Some(b))) => Value::Bytes(b.clone()),
        ColumnarValue::Scalar(ScalarValue::LargeBinary(Some(b))) => {
            // The dispatcher encodes complex Cypher values (List / Map /
            // Vector / Node / Edge) as LargeBinary serde_json bytes via
            // `procedure_call::value_to_columnar`. Decode back via the
            // existing `From<serde_json::Value> for Value` impl.
            serde_json::from_slice::<serde_json::Value>(b)
                .map_err(|e| unreadable(format!("procedure argument failed to decode: {e}")))?
                .into()
        }
        ColumnarValue::Scalar(s) if s.is_null() => Value::Null,
        other => {
            return Err(unreadable(format!(
                "procedure argument of type {} is not supported",
                other.data_type()
            )));
        }
    })
}

/// Convert every arg in one shot.
///
/// # Errors
///
/// An argument that does not decode or has no Cypher value. It used to reach
/// the procedure as NULL, as though the caller had left it out.
pub(super) fn columnar_args_to_values(args: &[ColumnarValue]) -> Result<Vec<Value>, FnError> {
    args.iter().map(columnar_to_value).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_argument_that_cannot_be_read_is_an_error_not_null() {
        for bad in [
            ScalarValue::LargeBinary(Some(b"{not json".to_vec())),
            ScalarValue::UInt64(Some(u64::MAX)),
            ScalarValue::Date32(Some(1)),
        ] {
            let args = [ColumnarValue::Scalar(bad.clone())];
            assert!(columnar_args_to_values(&args).is_err(), "{bad:?}");
        }
        let nulls = [
            ScalarValue::Null,
            ScalarValue::Int64(None),
            ScalarValue::Date32(None),
        ];
        let nulls: Vec<_> = nulls.into_iter().map(ColumnarValue::Scalar).collect();
        assert_eq!(
            columnar_args_to_values(&nulls).unwrap(),
            vec![Value::Null; 3]
        );
    }
}
