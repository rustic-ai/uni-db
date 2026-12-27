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
//!   helpers expect.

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

/// The default of an argument that is an empty map.
pub(super) fn empty_map() -> ScalarValue {
    uni_plugin::convert::dynamic_scalar(&Value::Map(Default::default()))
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

/// Convert every arg in one shot.
///
/// # Errors
///
/// An argument that does not decode or has no Cypher value. It used to reach
/// the procedure as NULL, as though the caller had left it out.
pub(super) fn columnar_args_to_values(args: &[ColumnarValue]) -> Result<Vec<Value>, FnError> {
    args.iter()
        .map(uni_plugin::convert::argument_value)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_argument_that_cannot_be_read_is_an_error_not_null() {
        for bad in [
            ScalarValue::LargeBinary(Some(b"{\"not\":\"codec\"}".to_vec())),
            ScalarValue::UInt64(Some(u64::MAX)),
            ScalarValue::Decimal128(Some(1), 5, 2),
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
