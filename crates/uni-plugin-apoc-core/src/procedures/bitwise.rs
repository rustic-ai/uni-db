// Rust guideline compliant
//! `apoc.bitwise.*` analogue — `uni.bitwise.*` procedures.
//!
//! Mirrors APOC's `apoc.bitwise.*` namespace. Lives in
//! `uni-plugin-apoc-core` because it is APOC-equivalent content, not a
//! replacement for a closed enum in the core engine.
//!
//! Ports the six legacy bitwise procedures
//! (`and`, `or`, `xor`, `not`, `shiftLeft`, `shiftRight`) from the
//! hardcoded match in `crates/uni-query/src/query/df_graph/procedure_call.rs`
//! to `ProcedurePlugin` registrations. Each procedure yields one row with
//! a single `result` column.
//!
//! The functions of the same names (`RETURN uni.bitwise.and(6, 3)`) are the
//! implementation, so that a call means what the function means: a null
//! argument gives null, and a shift by less than 0 or more than 63 is refused.

use std::sync::OnceLock;

use arrow_array::Array;
use arrow_schema::{DataType, Field};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::ColumnarValue;
use uni_common::Value;
use uni_plugin::traits::procedure::{
    NamedArgType, ProcedureContext, ProcedureMode, ProcedurePlugin, ProcedureSignature,
};
use uni_plugin::traits::scalar::ArgType;
use uni_plugin::{FnError, PluginError, PluginRegistrar, QName, SideEffects};

use super::support::{self, ApocProc, FloatToInt, batch_err, nullable_int_result};

/// Register `uni.bitwise.*` procedures into `r`.
///
/// # Errors
///
/// Returns [`PluginError::DuplicateRegistration`] if a qname is taken.
pub fn register_into(r: &mut PluginRegistrar<'_>) -> Result<(), PluginError> {
    support::register_all::<BitwiseProc>(r)
}

fn unary_sig(docs: &str) -> ProcedureSignature {
    ProcedureSignature {
        args: vec![NamedArgType {
            name: smol_str::SmolStr::new("x"),
            names: uni_plugin::traits::procedure::ArgNames::Nothing,
            ty: ArgType::Primitive(DataType::Int64),
            default: None,
            doc: "Integer input.".to_owned(),
        }],
        yields: vec![Field::new("result", DataType::Int64, true)],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode: ProcedureMode::Read,
        side_effects: SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: docs.to_owned(),
    }
}

fn binary_sig(docs: &str) -> ProcedureSignature {
    ProcedureSignature {
        args: vec![
            NamedArgType {
                name: smol_str::SmolStr::new("a"),
                names: uni_plugin::traits::procedure::ArgNames::Nothing,
                ty: ArgType::Primitive(DataType::Int64),
                default: None,
                doc: "First integer.".to_owned(),
            },
            NamedArgType {
                name: smol_str::SmolStr::new("b"),
                names: uni_plugin::traits::procedure::ArgNames::Nothing,
                ty: ArgType::Primitive(DataType::Int64),
                default: None,
                doc: "Second integer.".to_owned(),
            },
        ],
        yields: vec![Field::new("result", DataType::Int64, true)],
        reads: uni_plugin::traits::procedure::GraphReads::Nothing,
        mode: ProcedureMode::Read,
        side_effects: SideEffects::ReadOnly,
        null_handling: uni_plugin::traits::scalar::NullHandling::UserHandled,
        docs: docs.to_owned(),
    }
}

/// Implementations of all bitwise procedures via one discriminant.
#[derive(Debug, Clone, Copy)]
enum BitwiseProc {
    And,
    Or,
    Xor,
    Not,
    ShiftLeft,
    ShiftRight,
}

impl BitwiseProc {
    /// The function that computes this variant.
    fn function(self) -> &'static str {
        match self {
            Self::And => "uni.bitwise.and",
            Self::Or => "uni.bitwise.or",
            Self::Xor => "uni.bitwise.xor",
            Self::Not => "uni.bitwise.not",
            Self::ShiftLeft => "uni.bitwise.shiftLeft",
            Self::ShiftRight => "uni.bitwise.shiftRight",
        }
    }

    /// Canonical docstring per variant. The previous `register_into`
    /// strings were more descriptive than the `OnceLock` fallbacks
    /// ("Bitwise AND." vs "Bitwise AND of two integers."); we keep the
    /// descriptive form here.
    fn docs(&self) -> &'static str {
        match self {
            Self::And => "Bitwise AND of two integers.",
            Self::Or => "Bitwise OR of two integers.",
            Self::Xor => "Bitwise XOR of two integers.",
            Self::Not => "Bitwise NOT of an integer.",
            Self::ShiftLeft => "Bitwise left-shift of an integer.",
            Self::ShiftRight => "Bitwise right-shift of an integer.",
        }
    }
}

impl ApocProc for BitwiseProc {
    const ALL: &'static [Self] = &[
        Self::And,
        Self::Or,
        Self::Xor,
        Self::Not,
        Self::ShiftLeft,
        Self::ShiftRight,
    ];

    fn qname(&self) -> QName {
        match self {
            Self::And => QName::new("apoc-core", "bitwise.and"),
            Self::Or => QName::new("apoc-core", "bitwise.or"),
            Self::Xor => QName::new("apoc-core", "bitwise.xor"),
            Self::Not => QName::new("apoc-core", "bitwise.not"),
            Self::ShiftLeft => QName::new("apoc-core", "bitwise.shiftLeft"),
            Self::ShiftRight => QName::new("apoc-core", "bitwise.shiftRight"),
        }
    }

    fn index(&self) -> usize {
        *self as usize
    }

    fn build_signature(&self) -> ProcedureSignature {
        match self {
            Self::Not => unary_sig(self.docs()),
            _ => binary_sig(self.docs()),
        }
    }
}

impl ProcedurePlugin for BitwiseProc {
    fn signature(&self) -> &ProcedureSignature {
        static CACHE: OnceLock<Vec<ProcedureSignature>> = OnceLock::new();
        support::cached_signature(&CACHE, self)
    }

    fn invoke(
        &self,
        _ctx: ProcedureContext<'_>,
        args: &[ColumnarValue],
    ) -> Result<SendableRecordBatchStream, FnError> {
        let given = (0..args.len())
            .map(|idx| match &args[idx] {
                ColumnarValue::Scalar(value) if value.is_null() => Ok(Value::Null),
                ColumnarValue::Array(column) if column.len() == 1 && column.is_null(0) => {
                    Ok(Value::Null)
                }
                _ => support::extract_i64(args, idx, "bitwise", FloatToInt::Reject, true)
                    .map(Value::Int),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let result =
            uni_query_functions::expr_eval::eval_scalar_function(self.function(), &given, None)
                .map_err(|e| FnError::new(FnError::CODE_TYPE_COERCION, e.to_string()))?;

        let (schema, array) = nullable_int_result(result.as_i64());
        support::one_row_stream(schema, array, batch_err::BITWISE, "bitwise")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;
    use datafusion::scalar::ScalarValue;
    use futures::StreamExt;

    async fn invoke_one(proc: BitwiseProc, args: Vec<i64>) -> i64 {
        let cols: Vec<ColumnarValue> = args
            .into_iter()
            .map(|v| ColumnarValue::Scalar(ScalarValue::Int64(Some(v))))
            .collect();
        let mut stream = proc.invoke(ProcedureContext::default(), &cols).unwrap();
        let batch = stream.next().await.unwrap().unwrap();
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        col.value(0)
    }

    #[tokio::test]
    async fn and_computes_bitwise_and() {
        assert_eq!(
            invoke_one(BitwiseProc::And, vec![0b1100, 0b1010]).await,
            0b1000
        );
    }

    #[tokio::test]
    async fn or_computes_bitwise_or() {
        assert_eq!(
            invoke_one(BitwiseProc::Or, vec![0b1100, 0b1010]).await,
            0b1110
        );
    }

    #[tokio::test]
    async fn xor_computes_bitwise_xor() {
        assert_eq!(
            invoke_one(BitwiseProc::Xor, vec![0b1100, 0b1010]).await,
            0b0110
        );
    }

    #[tokio::test]
    async fn not_computes_bitwise_not() {
        assert_eq!(invoke_one(BitwiseProc::Not, vec![0]).await, !0_i64);
    }

    #[tokio::test]
    async fn shift_left_shifts_left() {
        assert_eq!(invoke_one(BitwiseProc::ShiftLeft, vec![1, 4]).await, 16);
    }

    #[tokio::test]
    async fn shift_right_shifts_right() {
        assert_eq!(invoke_one(BitwiseProc::ShiftRight, vec![16, 2]).await, 4);
    }

    #[test]
    fn a_shift_out_of_range_is_refused() {
        for proc in [BitwiseProc::ShiftLeft, BitwiseProc::ShiftRight] {
            for amount in [64, 65, -1] {
                let args = [1, amount].map(|v| ColumnarValue::Scalar(ScalarValue::Int64(Some(v))));
                let Err(err) = proc.invoke(ProcedureContext::default(), &args) else {
                    panic!("{proc:?} by {amount} was accepted");
                };
                assert!(err.to_string().contains("between 0 and 63"), "{err}");
            }
        }
    }

    #[tokio::test]
    async fn a_null_argument_gives_null() {
        for null in [ScalarValue::Int64(None), ScalarValue::Null] {
            let args = [null, ScalarValue::Int64(Some(1))].map(ColumnarValue::Scalar);
            let mut stream = BitwiseProc::And
                .invoke(ProcedureContext::default(), &args)
                .unwrap();
            let batch = stream.next().await.unwrap().unwrap();
            assert!(batch.column(0).is_null(0));
        }
    }
}
